//! A broker.

mod error;
mod market_data_subscription;
mod market_depth_subscription;
mod news_subscription;

pub use self::error::BrokerError;
use self::{
    market_data_subscription::MarketDataSubscription,
    market_depth_subscription::MarketDepthSubscription, news_subscription::NewsSubscription,
};
use crate::{
    bar_builder::BarBuilder,
    bar_interval::BarInterval,
    bar_store::BarStore,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError, OrderResultStream},
    external_order_store::ExternalOrderStore,
    news_store::NewsStore,
    price_tick_store::PriceTickStore,
    size_tick_store::SizeTickStore,
    trade_store::TradeStore,
};
use alloc::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use chrono::{DateTime, Utc};
use core::time::Duration;
use futures::{StreamExt, future::try_join_all};
use mafty::{
    Contract, ContractId, ContractValue, Currency, MarketData, MarketDataHistory, MarketDepth,
    NewsArticle, Order, OrderAnalysis, OrderFulfillment, OrderValue, Portfolio, Tick, TickType,
    Timer, TransientJobProcessor,
};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Meter},
};
use rust_decimal::Decimal;
use scc::{HashMap, hash_map::Entry};
use tokio::{spawn, time::sleep, try_join};
use tracing::{info, warn};
use uuid::Uuid;

const ORDER_ID_RESOLUTION_RETRY_INTERVAL: Duration = Duration::from_millis(500);
const MAX_ORDER_ID_RESOLUTION_RETRY_COUNT: usize = 5;
const MARKET_DEPTH_LEVELS: usize = 20;
const SUBSCRIPTION_STREAM_ENDED_MESSAGE: &str = "subscription stream ended";

// TODO Record bars for every interval.
const BAR_INTERVAL: BarInterval = BarInterval::Day;

struct Metrics {
    orders: Counter<u64>,
    orders_submitted: Counter<u64>,
    orders_failed: Counter<u64>,
    orders_fulfilled: Counter<u64>,
    orders_cancelled: Counter<u64>,
    order_quantity: Counter<f64>,
    order_quantity_submitted: Counter<f64>,
    order_quantity_failed: Counter<f64>,
    order_quantity_fulfilled: Counter<f64>,
    order_quantity_cancelled: Counter<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            orders: meter.u64_counter("orders").build(),
            orders_submitted: meter.u64_counter("orders.submitted").build(),
            orders_failed: meter.u64_counter("orders.failed").build(),
            orders_fulfilled: meter.u64_counter("orders.fulfilled").build(),
            orders_cancelled: meter.u64_counter("orders.cancelled").build(),
            order_quantity: meter.f64_counter("order_quantity").build(),
            order_quantity_submitted: meter.f64_counter("order_quantity.submitted").build(),
            order_quantity_failed: meter.f64_counter("order_quantity.failed").build(),
            order_quantity_fulfilled: meter.f64_counter("order_quantity.fulfilled").build(),
            order_quantity_cancelled: meter.f64_counter("order_quantity.cancelled").build(),
        }
    }
}

/// A broker.
pub struct Broker {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
    size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
    bar_store: Arc<dyn BarStore + Send + Sync>,
    external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    news_store: Arc<dyn NewsStore + Send + Sync>,
    transient_job_processor: Arc<TransientJobProcessor>,
    timer: Arc<dyn Timer + Send + Sync>,
    metrics: Arc<Metrics>,
    market_data_subscriptions: Arc<HashMap<ContractId, MarketDataSubscription>>,
    market_depth_subscriptions: Arc<HashMap<ContractId, MarketDepthSubscription>>,
    contract_news_subscriptions: Arc<HashMap<ContractId, NewsSubscription>>,
}

impl Broker {
    /// Creates a broker.
    #[allow(clippy::too_many_arguments)]
    pub async fn try_new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
        size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
        bar_store: Arc<dyn BarStore + Send + Sync>,
        external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        news_store: Arc<dyn NewsStore + Send + Sync>,
        transient_job_processor: Arc<TransientJobProcessor>,
        timer: Arc<dyn Timer + Send + Sync>,
        meter: &Meter,
    ) -> Result<Self, BrokerError> {
        let metrics = Arc::new(Metrics::new(meter));

        if let Some(mut stream) = client.subscribe_news().await? {
            transient_job_processor.spawn({
                let news_store = news_store.clone();

                async move {
                    while let Some(article) = stream.next().await.transpose()? {
                        news_store.create(&article).await?;
                    }

                    Err(BrokerError::NewsStreamEnded)
                }
            })?;
        }

        transient_job_processor.spawn({
            let contract_store = contract_store.clone();
            let external_order_store = external_order_store.clone();
            let trade_store = trade_store.clone();
            let metrics = metrics.clone();
            let order_results = client.order_results().await?;

            async move {
                process_order_results(
                    contract_store.as_ref(),
                    external_order_store.as_ref(),
                    trade_store.as_ref(),
                    metrics.as_ref(),
                    order_results,
                )
                .await
            }
        })?;

        Ok(Self {
            client,
            contract_store,
            price_tick_store,
            size_tick_store,
            bar_store,
            external_order_store,
            trade_store,
            news_store,
            transient_job_processor,
            timer,
            metrics,
            market_data_subscriptions: Default::default(),
            market_depth_subscriptions: Default::default(),
            contract_news_subscriptions: Default::default(),
        })
    }

    /// Returns `true` if the account is a paper account.
    pub fn is_paper(&self, account: Uuid) -> Result<bool, BrokerError> {
        self.validate_account(account)?;

        Ok(self.client.is_paper(account)?)
    }

    fn validate_account(&self, account: Uuid) -> Result<(), BrokerError> {
        if self.client.has_account(account) {
            Ok(())
        } else {
            Err(BrokerError::AccountNotFound(account))
        }
    }

    /// Returns a contract by ID.
    pub async fn get_contract(&self, contract_id: ContractId) -> Result<Contract, BrokerError> {
        Ok(self.contract_store.get(contract_id).await?)
    }

    /// Returns contracts by IDs.
    pub async fn list_contracts(&self, ids: &[ContractId]) -> Result<Vec<Contract>, BrokerError> {
        Ok(self.contract_store.list(ids).await?)
    }

    /// Returns whether a contract is subscribed to market data.
    pub async fn is_market_data_subscribed(&self, contract_id: ContractId) -> bool {
        self.market_data_subscriptions
            .contains_async(&contract_id)
            .await
    }

    /// Returns subscribed contracts.
    pub async fn subscribed_contracts(&self) -> Result<Vec<Contract>, BrokerError> {
        let mut ids = vec![];

        self.market_data_subscriptions
            .iter_async(|id, _| {
                ids.push(*id);
                true
            })
            .await;

        Ok(self.contract_store.list(&ids).await?)
    }

    /// Subscribes to market data for given contracts.
    pub async fn subscribe_market_data(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<(), BrokerError> {
        for &contract_id in contract_ids {
            self.market_data_subscriptions
                .remove_if_async(&contract_id, |subscription| subscription.error().is_some())
                .await;

            let Entry::Vacant(entry) = self
                .market_data_subscriptions
                .entry_async(contract_id)
                .await
            else {
                continue;
            };

            let contract = self.contract_store.get(contract_id).await?;
            let mut stream = self.client.subscribe_market_data(&contract).await?;

            let mut occupied = entry.insert_entry(MarketDataSubscription::new(Utc::now()));

            let subscriptions = self.market_data_subscriptions.clone();
            let price_tick_store = self.price_tick_store.clone();
            let size_tick_store = self.size_tick_store.clone();
            let bar_store = self.bar_store.clone();
            let mut bar_builder = BarBuilder::new(BAR_INTERVAL);
            let consumer = spawn(async move {
                let error = loop {
                    match stream.next().await {
                        Some(Ok(ticks)) => {
                            price_tick_store.create(contract_id, ticks.prices()).await?;
                            size_tick_store.create(contract_id, ticks.sizes()).await?;

                            let last_sizes = last_sizes_by_time(ticks.sizes());

                            for tick in ticks.prices() {
                                if tick.r#type() == TickType::Last
                                    && let Some(&size) = last_sizes.get(&tick.time())
                                {
                                    for bar in
                                        bar_builder.update(tick.value(), size, tick.time())?
                                    {
                                        bar_store.create(contract_id, &bar).await?;
                                    }
                                }
                            }
                        }
                        Some(Err(error)) => break error,
                        None => {
                            break ExternalBrokerClientError::new(
                                SUBSCRIPTION_STREAM_ENDED_MESSAGE,
                            );
                        }
                    }
                };

                subscriptions
                    .update_async(&contract_id, |_, subscription| {
                        subscription.set_error(error);
                    })
                    .await;

                Ok::<_, BrokerError>(())
            });

            occupied.get_mut().set_handle(consumer.abort_handle());
            drop(occupied);

            self.transient_job_processor.spawn(async move {
                match consumer.await {
                    Ok(result) => result,
                    Err(error) if error.is_cancelled() => Ok(()),
                    Err(error) => Err(error.into()),
                }
            })?;
        }

        Ok(())
    }

    /// Subscribes to market depth updates for a contract.
    pub async fn subscribe_market_depth(&self, contract_id: ContractId) -> Result<(), BrokerError> {
        self.market_depth_subscriptions
            .remove_if_async(&contract_id, |subscription| subscription.error().is_some())
            .await;

        let Entry::Vacant(entry) = self
            .market_depth_subscriptions
            .entry_async(contract_id)
            .await
        else {
            return Ok(());
        };

        let contract = self.contract_store.get(contract_id).await?;
        let mut stream = self
            .client
            .subscribe_market_depth(&contract, MARKET_DEPTH_LEVELS)
            .await?;

        let mut occupied = entry.insert_entry(MarketDepthSubscription::new(MarketDepth::new(
            vec![],
            vec![],
            self.timer.now().await,
        )));

        let subscriptions = self.market_depth_subscriptions.clone();
        let consumer = spawn(async move {
            let error = loop {
                match stream.next().await {
                    Some(Ok(update)) => {
                        subscriptions
                            .update_async(&contract_id, |_, subscription| {
                                subscription.depth_mut().apply(update);
                            })
                            .await;
                    }
                    Some(Err(error)) => break error,
                    None => {
                        break ExternalBrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE);
                    }
                }
            };

            subscriptions
                .update_async(&contract_id, |_, subscription| {
                    subscription.set_error(error);
                })
                .await;

            Ok::<_, BrokerError>(())
        });

        occupied.get_mut().set_handle(consumer.abort_handle());
        drop(occupied);

        self.transient_job_processor.spawn(async move {
            match consumer.await {
                Ok(result) => result,
                Err(error) if error.is_cancelled() => Ok(()),
                Err(error) => Err(error.into()),
            }
        })?;

        Ok(())
    }

    /// Unsubscribes from market depth updates for a contract.
    pub async fn unsubscribe_market_depth(
        &self,
        contract_id: ContractId,
    ) -> Result<(), BrokerError> {
        self.market_depth_subscriptions
            .remove_async(&contract_id)
            .await
            .ok_or(BrokerError::ContractNotSubscribed(contract_id))?;

        Ok(())
    }

    /// Returns news articles.
    pub async fn news_articles(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, BrokerError> {
        Ok(self.news_store.latest(since).await?)
    }

    /// Subscribes to news for a contract.
    pub async fn subscribe_contract_news(
        &self,
        contract_id: ContractId,
    ) -> Result<(), BrokerError> {
        self.contract_news_subscriptions
            .remove_if_async(&contract_id, |subscription| subscription.error().is_some())
            .await;

        let Entry::Vacant(entry) = self
            .contract_news_subscriptions
            .entry_async(contract_id)
            .await
        else {
            return Ok(());
        };

        let mut stream = self
            .client
            .subscribe_contract_news(&self.contract_store.get(contract_id).await?)
            .await?;

        let mut occupied = entry.insert_entry(NewsSubscription::new());

        let subscriptions = self.contract_news_subscriptions.clone();
        let news_store = self.news_store.clone();
        let consumer = spawn(async move {
            let error = loop {
                match stream.next().await {
                    Some(Ok(article)) => {
                        news_store
                            .create_for_contract(contract_id, &article)
                            .await?
                    }
                    Some(Err(error)) => break error,
                    None => {
                        break ExternalBrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE);
                    }
                }
            };

            subscriptions
                .update_async(&contract_id, |_, subscription| {
                    subscription.set_error(error);
                })
                .await;

            Ok::<_, BrokerError>(())
        });

        occupied.get_mut().set_handle(consumer.abort_handle());
        drop(occupied);

        self.transient_job_processor.spawn(async move {
            match consumer.await {
                Ok(result) => result,
                Err(error) if error.is_cancelled() => Ok(()),
                Err(error) => Err(error.into()),
            }
        })?;

        Ok(())
    }

    /// Returns news articles for a contract.
    pub async fn contract_news_articles(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, BrokerError> {
        self.contract_news_subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .error()
                    .cloned()
                    .map_or(Ok(()), |error| Err(BrokerError::from(error)))
            })
            .await
            .ok_or(BrokerError::ContractNewsNotSubscribed(contract_id))??;

        Ok(self
            .news_store
            .latest_for_contract(contract_id, since)
            .await?)
    }

    /// Returns contracts.
    pub async fn contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<Contract>, BrokerError> {
        if let Some(exchange) = exchange
            && let Some(contract) = self
                .contract_store
                .find(&ContractValue::new(
                    symbol.into(),
                    currency,
                    exchange.into(),
                ))
                .await?
        {
            return Ok(vec![contract]);
        }

        try_join_all(
            self.client
                .contracts(symbol, currency, exchange)
                .await?
                .into_iter()
                .map(|value| async move {
                    Ok(
                        if let Some(contract) = self.contract_store.find(&value).await? {
                            contract
                        } else {
                            self.contract_store.create(&value).await?
                        },
                    )
                }),
        )
        .await
    }

    /// Returns a portfolio.
    pub async fn portfolio(&self, account: Uuid) -> Result<Portfolio, BrokerError> {
        self.validate_account(account)?;

        let (cash, positions) =
            try_join!(self.client.cash(account), self.client.positions(account))?;

        Ok(Portfolio::new(
            cash,
            try_join_all(
                positions
                    .into_iter()
                    .map(|(contract, position)| async move {
                        Ok::<_, BrokerError>((
                            self.contracts(
                                contract.symbol(),
                                contract.currency(),
                                Some(contract.exchange()),
                            )
                            .await?
                            .into_iter()
                            .next()
                            .ok_or(BrokerError::ContractNotAvailable(contract))?
                            .id(),
                            position,
                        ))
                    }),
            )
            .await?
            .into_iter()
            .collect(),
        ))
    }

    /// Returns market data.
    pub async fn market_data(&self, contract_id: ContractId) -> Result<MarketData, BrokerError> {
        let since = self
            .market_data_subscription(contract_id)
            .await?
            .ok_or(BrokerError::ContractNotSubscribed(contract_id))?;

        let (price_ticks, size_ticks) = try_join!(
            self.price_tick_store.latest(contract_id, since),
            self.size_tick_store.latest(contract_id, since),
        )?;

        Ok(size_ticks.iter().fold(
            price_ticks.iter().fold(
                MarketData::new(
                    contract_id,
                    price_ticks
                        .iter()
                        .map(Tick::time)
                        .chain(size_ticks.iter().map(Tick::time))
                        .max()
                        .unwrap_or(since),
                ),
                apply_price_tick,
            ),
            apply_size_tick,
        ))
    }

    /// Returns a market data history.
    pub async fn market_data_history(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
        price_tick_types: &[TickType],
        size_tick_types: &[TickType],
    ) -> Result<MarketDataHistory, BrokerError> {
        let since = self
            .market_data_subscription(contract_id)
            .await?
            .ok_or(BrokerError::ContractNotSubscribed(contract_id))?
            .max(since);

        let (price_ticks, size_ticks) = try_join!(
            self.price_tick_store
                .history(contract_id, since, price_tick_types),
            self.size_tick_store
                .history(contract_id, since, size_tick_types),
        )?;

        Ok(MarketDataHistory::new(
            contract_id,
            since,
            price_ticks,
            size_ticks,
        ))
    }

    /// Returns a market depth snapshot.
    pub async fn market_depth(&self, contract_id: ContractId) -> Result<MarketDepth, BrokerError> {
        self.market_depth_subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.error().cloned().map_or_else(
                    || Ok(subscription.depth().clone()),
                    |error| Err(error.into()),
                )
            })
            .await
            .ok_or(BrokerError::ContractNotSubscribed(contract_id))?
    }

    /// Submits an order.
    pub async fn submit_order(
        &self,
        order: &OrderValue,
        rationale: &str,
        account: Uuid,
    ) -> Result<Order, BrokerError> {
        self.validate_account(account)?;

        let contract = self.contract_store.get(order.contract_id()).await?;
        let order = self
            .trade_store
            .create_order(order, rationale, account)
            .await?;
        let attributes = order_attributes(&contract, &order, account);
        let quantity = order.quantity().try_into()?;

        self.metrics.orders.add(1, &attributes);
        self.metrics.order_quantity.add(quantity, &attributes);

        let external_order = match self.client.submit_order(account, &order, &contract).await {
            Ok(external_order) => external_order,
            Err(error) => {
                self.trade_store
                    .update_order_result(order.id(), &Err(error.to_string()))
                    .await?;

                self.metrics.orders_failed.add(1, &attributes);
                self.metrics
                    .order_quantity_failed
                    .add(quantity, &attributes);

                warn!(
                    order_id = %order.id(),
                    contract_id = %order.contract_id(),
                    quantity = %order.quantity(),
                    side = %order.side(),
                    type = %order.r#type(),
                    %error,
                    "order failed",
                );

                return Err(error.into());
            }
        };

        self.external_order_store
            .create(order.id(), &external_order)
            .await?;

        info!(
            contract_id = %order.contract_id(),
            order_id = %order.id(),
            quantity = %order.quantity(),
            side = %order.side(),
            type = %order.r#type(),
            "order submitted",
        );

        self.metrics.orders_submitted.add(1, &attributes);
        self.metrics
            .order_quantity_submitted
            .add(quantity, &attributes);

        Ok(order)
    }

    /// Returns an order result.
    pub async fn order_result(
        &self,
        order_id: Uuid,
        account: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, BrokerError> {
        Ok(self.trade_store.order_result(order_id, account).await?)
    }

    /// Returns order results.
    pub async fn order_results(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        account: Uuid,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, BrokerError> {
        Ok(self.trade_store.order_results(from, to, account).await?)
    }

    /// Cancels an order.
    pub async fn cancel_order(&self, order_id: Uuid, account: Uuid) -> Result<(), BrokerError> {
        if self
            .trade_store
            .order_result(order_id, account)
            .await?
            .ok_or(BrokerError::OrderNotFound(order_id))?
            .1
            .is_some()
        {
            return Err(BrokerError::OrderAlreadyCompleted(order_id));
        }

        let external_order = self
            .external_order_store
            .get(order_id)
            .await?
            .ok_or(BrokerError::OrderNotFound(order_id))?;

        info!(
            %order_id,
            broker = %external_order.broker(),
            external_id = external_order.id(),
            "cancelling order",
        );

        self.client
            .cancel_order(account, external_order.id())
            .await?;

        Ok(())
    }

    /// Analyzes an order.
    pub async fn analyze_order(
        &self,
        order: &OrderValue,
        account: Uuid,
    ) -> Result<OrderAnalysis, BrokerError> {
        self.validate_account(account)?;

        Ok(self
            .client
            .analyze_order(
                account,
                order,
                &self.contract_store.get(order.contract_id()).await?,
            )
            .await?)
    }

    async fn market_data_subscription(
        &self,
        contract_id: ContractId,
    ) -> Result<Option<DateTime<Utc>>, BrokerError> {
        self.market_data_subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.error().cloned().map_or_else(
                    || Ok(subscription.subscribed_at()),
                    |error| Err(BrokerError::from(error)),
                )
            })
            .await
            .transpose()
    }
}

async fn process_order_results(
    contract_store: &(dyn ContractStore + Send + Sync),
    external_order_store: &(dyn ExternalOrderStore + Send + Sync),
    trade_store: &(dyn TradeStore + Send + Sync),
    metrics: &Metrics,
    mut stream: OrderResultStream,
) -> Result<(), BrokerError> {
    // TODO Handle cancellation after partial fill.
    while let Some(entry) = stream.next().await.transpose()? {
        let order_id =
            resolve_order_id(external_order_store, &entry.external_id, entry.account).await?;

        if !trade_store
            .update_order_result(order_id, &entry.result)
            .await?
        {
            continue;
        }

        let (order, _) = trade_store
            .order_result(order_id, entry.account)
            .await?
            .ok_or(BrokerError::OrderNotFound(order_id))?;
        let attributes = order_attributes(
            &contract_store.get(order.contract_id()).await?,
            &order,
            entry.account,
        );

        match &entry.result {
            Ok(fulfillment) => {
                metrics.orders_fulfilled.add(1, &attributes);
                metrics
                    .order_quantity_fulfilled
                    .add(fulfillment.quantity().try_into()?, &attributes);

                info!(
                    order_id = %order.id(),
                    price = %fulfillment.price(),
                    quantity = %fulfillment.quantity(),
                    commission = %fulfillment.commission(),
                    commission_currency = %fulfillment.commission_currency(),
                    "order fulfilled",
                );
            }
            Err(error) => {
                metrics.orders_cancelled.add(1, &attributes);
                metrics
                    .order_quantity_cancelled
                    .add(order.quantity().try_into()?, &attributes);

                warn!(order_id = %order.id(), %error, "order cancelled");
            }
        }
    }

    Err(BrokerError::OrderResultStreamEnded)
}

async fn resolve_order_id(
    external_order_store: &(dyn ExternalOrderStore + Send + Sync),
    external_id: &str,
    account: Uuid,
) -> Result<Uuid, BrokerError> {
    for _ in 0..=MAX_ORDER_ID_RESOLUTION_RETRY_COUNT {
        if let Some(id) = external_order_store
            .resolve_id(external_id, account)
            .await?
        {
            return Ok(id);
        }

        sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL).await;
    }

    Err(BrokerError::ExternalOrderNotFound(external_id.to_owned()))
}

fn order_attributes(contract: &Contract, order: &Order, account: Uuid) -> [KeyValue; 4] {
    [
        KeyValue::new("symbol", contract.symbol().to_owned()),
        KeyValue::new("exchange", contract.exchange().to_owned()),
        KeyValue::new("side", order.side().to_string()),
        KeyValue::new("account", account.to_string()),
    ]
}

fn last_sizes_by_time(sizes: &[Tick<u64>]) -> BTreeMap<DateTime<Utc>, u64> {
    sizes
        .iter()
        .filter(|tick| tick.r#type() == TickType::Last)
        .map(|tick| (tick.time(), tick.value()))
        .collect()
}

fn apply_price_tick(data: MarketData, tick: &Tick<Decimal>) -> MarketData {
    let value = Some(tick.value());

    match tick.r#type() {
        TickType::Ask => data.with_ask(value),
        TickType::Bid => data.with_bid(value),
        TickType::Close => data.with_close(value),
        TickType::FiftyTwoWeekHigh => data.with_fifty_two_week_high(value),
        TickType::FiftyTwoWeekLow => data.with_fifty_two_week_low(value),
        TickType::High => data.with_high(value),
        TickType::HistoricalVolatility => data.with_historical_volatility(value),
        TickType::ImpliedVolatility => data.with_implied_volatility(value),
        TickType::Last => data.with_last(value),
        TickType::Low => data.with_low(value),
        TickType::Open => data.with_open(value),
        TickType::ThirteenWeekHigh => data.with_thirteen_week_high(value),
        TickType::ThirteenWeekLow => data.with_thirteen_week_low(value),
        TickType::TwentySixWeekHigh => data.with_twenty_six_week_high(value),
        TickType::TwentySixWeekLow => data.with_twenty_six_week_low(value),
        TickType::Vwap => data.with_vwap(value),
        _ => {
            warn!(r#type = %tick.r#type(), "skipped price tick");
            data
        }
    }
}

fn apply_size_tick(data: MarketData, tick: &Tick<u64>) -> MarketData {
    let value = Some(tick.value()).filter(|&value| value > 0);

    match tick.r#type() {
        TickType::Ask => data.with_ask_size(value),
        TickType::AverageVolume => data.with_average_volume(value),
        TickType::Bid => data.with_bid_size(value),
        TickType::FiveMinuteVolume => data.with_five_minute_volume(value),
        TickType::Last => data.with_last_size(value),
        TickType::TenMinuteVolume => data.with_ten_minute_volume(value),
        TickType::ThreeMinuteVolume => data.with_three_minute_volume(value),
        TickType::Volume => data.with_volume(value),
        _ => {
            warn!(r#type = %tick.r#type(), "skipped size tick");
            data
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoBarStore, TursoContractStore, TursoExternalOrderStore, TursoNewsStore,
        TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore,
        bar_store::BarStore,
        external_broker_client::StubExternalBrokerClient,
        store::turso::create_test_database,
        test::{LIVE_ACCOUNT, PAPER_ACCOUNT},
        trade_store::TradeStore,
    };
    use chrono::DateTime;
    use mafty::{
        ClockTimer, ContractValue, Currency, MarketDepthOperation, MarketDepthSide,
        MarketDepthUpdate, OrderSide, OrderType, OrderValue, Position, TickSet, TimeInForce,
    };
    use rust_decimal::Decimal;
    use tokio::task::yield_now;
    use turso::Database;

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_contract() -> Contract {
        Contract::restore(
            ContractId::new(1),
            "AAPL".into(),
            Currency::Usd,
            "SMART".into(),
        )
    }

    fn sample_price_ticks(time: DateTime<Utc>) -> Vec<Tick<Decimal>> {
        vec![
            Tick::new(TickType::Open, Decimal::new(14900, 2), time),
            Tick::new(TickType::High, Decimal::new(15200, 2), time),
            Tick::new(TickType::Low, Decimal::new(14850, 2), time),
            Tick::new(TickType::Close, Decimal::new(15100, 2), time),
        ]
    }

    fn sample_size_ticks(time: DateTime<Utc>) -> Vec<Tick<u64>> {
        vec![
            Tick::new(TickType::Volume, 1_000_000u64, time),
            Tick::new(TickType::Last, 100u64, time),
        ]
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_positions() -> BTreeMap<ContractValue, Position> {
        [(
            ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    async fn create_database_with_sample_contract() -> Database {
        let database = create_test_database().await;

        TursoContractStore::new(database.clone())
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        database
    }

    async fn create_broker() -> (
        Broker,
        Arc<StubExternalBrokerClient>,
        Arc<TursoPriceTickStore>,
        Arc<TursoSizeTickStore>,
        Arc<TursoTradeStore>,
    ) {
        let database = create_database_with_sample_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let client = Arc::new(StubExternalBrokerClient::new(
            sample_cash(),
            sample_positions(),
            vec![],
        ));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));

        (
            Broker::try_new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                size_tick_store.clone(),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                trade_store.clone(),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap(),
            client,
            price_tick_store,
            size_tick_store,
            trade_store,
        )
    }

    async fn populate_ticks(
        price_tick_store: &TursoPriceTickStore,
        size_tick_store: &TursoSizeTickStore,
        time: DateTime<Utc>,
    ) {
        price_tick_store
            .create(sample_contract().id(), &sample_price_ticks(time))
            .await
            .unwrap();

        size_tick_store
            .create(sample_contract().id(), &sample_size_ticks(time))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn read_market_data_since_subscription_started() {
        let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

        broker
            .subscribe_market_data(&[sample_contract().id()].into())
            .await
            .unwrap();
        populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

        let data = broker.market_data(sample_contract().id()).await.unwrap();

        assert_eq!(data.contract_id(), sample_contract().id());
        assert_eq!(data.open(), Some(Decimal::new(14900, 2)));
        assert_eq!(data.high(), Some(Decimal::new(15200, 2)));
        assert_eq!(data.low(), Some(Decimal::new(14850, 2)));
        assert_eq!(data.close(), Some(Decimal::new(15100, 2)));
        assert_eq!(data.volume(), Some(1_000_000));
        assert_eq!(data.last_size(), Some(100));
    }

    #[tokio::test]
    async fn fail_market_data_for_unsubscribed_contract() {
        let (broker, ..) = create_broker().await;

        assert_eq!(
            broker.market_data(sample_contract().id()).await,
            Err(BrokerError::ContractNotSubscribed(sample_contract().id())),
        );
    }

    #[tokio::test]
    async fn fall_back_to_subscription_time_for_ticks_before_subscription_started() {
        let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

        populate_ticks(&price_tick_store, &size_tick_store, sample_time()).await;

        let before = Utc::now();
        broker
            .subscribe_market_data(&[sample_contract().id()].into())
            .await
            .unwrap();
        let after = Utc::now();

        let data = broker.market_data(sample_contract().id()).await.unwrap();

        assert_eq!(data.contract_id(), sample_contract().id());
        assert!(data.timestamp() >= before);
        assert!(data.timestamp() <= after);
    }

    mod market_data_subscription_error {
        use super::*;
        use crate::external_broker_client::ExternalBrokerClientError;
        use tokio::time::timeout;

        async fn create_broker_with_tick_error(
            error: ExternalBrokerClientError,
        ) -> (Broker, Arc<TransientJobProcessor>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_tick_stream_error(error),
            );
            let transient_job_processor = Arc::new(TransientJobProcessor::new());

            (
                Broker::try_new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoPriceTickStore::new(database.clone())),
                    Arc::new(TursoSizeTickStore::new(database.clone())),
                    Arc::new(TursoBarStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(
                        database.clone(),
                        timer.clone(),
                    )),
                    Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                    Arc::new(TursoNewsStore::new(database, timer.clone())),
                    transient_job_processor.clone(),
                    timer,
                    &opentelemetry::global::meter("gigi"),
                )
                .await
                .unwrap(),
                transient_job_processor,
            )
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_data_query() {
            let (broker, _) =
                create_broker_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                broker.market_data(sample_contract().id()).await,
                Err(BrokerError::Client(ExternalBrokerClientError::new(
                    "stream broken",
                ))),
            );
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_data_history_query() {
            let (broker, _) =
                create_broker_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                broker
                    .market_data_history(
                        sample_contract().id(),
                        DateTime::<Utc>::MIN_UTC,
                        &[TickType::Last],
                        &[TickType::Volume],
                    )
                    .await,
                Err(BrokerError::Client(ExternalBrokerClientError::new(
                    "stream broken",
                ))),
            );
        }

        #[tokio::test]
        async fn keep_returning_stream_error_across_queries() {
            let (broker, _) =
                create_broker_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            for _ in 0..3 {
                assert!(matches!(
                    broker.market_data(sample_contract().id()).await,
                    Err(BrokerError::Client(_)),
                ));
            }
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_stream_error() {
            let (broker, transient_job_processor) =
                create_broker_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.market_data(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));
            assert!(
                timeout(Duration::from_millis(50), transient_job_processor.run())
                    .await
                    .is_err(),
            );
        }

        #[tokio::test]
        async fn surface_stream_end_as_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .close_streams_after_items(),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.market_data(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let (broker, _) =
                create_broker_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.market_data(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            broker.market_data(sample_contract().id()).await.unwrap();
        }

        #[tokio::test]
        async fn persist_ticks_recorded_before_stream_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
            let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));
            let client = Arc::new(
                StubExternalBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![TickSet::new(
                        sample_price_ticks(sample_time()),
                        sample_size_ticks(sample_time()),
                    )],
                )
                .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken")),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                size_tick_store.clone(),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            assert!(matches!(
                broker.market_data(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));

            assert_eq!(
                price_tick_store
                    .latest(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .len(),
                sample_price_ticks(sample_time()).len(),
            );
            assert_eq!(
                size_tick_store
                    .latest(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .len(),
                sample_size_ticks(sample_time()).len(),
            );
        }
    }

    mod market_data_history {
        use super::*;

        const ALL_PRICE_TICK_TYPES: &[TickType] = &[
            TickType::Open,
            TickType::High,
            TickType::Low,
            TickType::Close,
            TickType::Last,
        ];
        const ALL_SIZE_TICK_TYPES: &[TickType] = &[TickType::Last, TickType::Volume];

        #[tokio::test]
        async fn return_ticks_recorded_after_subscription() {
            let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = broker
                .market_data_history(
                    sample_contract().id(),
                    DateTime::<Utc>::MIN_UTC,
                    ALL_PRICE_TICK_TYPES,
                    ALL_SIZE_TICK_TYPES,
                )
                .await
                .unwrap();

            assert_eq!(history.contract_id(), sample_contract().id());
            assert_eq!(
                history.price_ticks().len(),
                sample_price_ticks(Utc::now()).len(),
            );
            assert_eq!(
                history.size_ticks().len(),
                sample_size_ticks(Utc::now()).len(),
            );
        }

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (broker, ..) = create_broker().await;

            assert_eq!(
                broker
                    .market_data_history(
                        sample_contract().id(),
                        DateTime::<Utc>::MIN_UTC,
                        ALL_PRICE_TICK_TYPES,
                        ALL_SIZE_TICK_TYPES,
                    )
                    .await,
                Err(BrokerError::ContractNotSubscribed(sample_contract().id())),
            );
        }

        #[tokio::test]
        async fn skip_ticks_recorded_before_subscription() {
            let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

            populate_ticks(&price_tick_store, &size_tick_store, sample_time()).await;
            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            let history = broker
                .market_data_history(
                    sample_contract().id(),
                    DateTime::<Utc>::MIN_UTC,
                    ALL_PRICE_TICK_TYPES,
                    ALL_SIZE_TICK_TYPES,
                )
                .await
                .unwrap();

            assert!(history.price_ticks().is_empty());
            assert!(history.size_ticks().is_empty());
        }

        #[tokio::test]
        async fn skip_ticks_before_caller_provided_since() {
            let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = broker
                .market_data_history(
                    sample_contract().id(),
                    Utc::now() + chrono::Duration::days(1),
                    ALL_PRICE_TICK_TYPES,
                    ALL_SIZE_TICK_TYPES,
                )
                .await
                .unwrap();

            assert!(history.price_ticks().is_empty());
            assert!(history.size_ticks().is_empty());
        }

        #[tokio::test]
        async fn return_only_requested_price_tick_types() {
            let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = broker
                .market_data_history(
                    sample_contract().id(),
                    DateTime::<Utc>::MIN_UTC,
                    &[TickType::Close],
                    &[],
                )
                .await
                .unwrap();

            assert_eq!(history.price_ticks().len(), 1);
            assert_eq!(history.price_ticks()[0].r#type(), TickType::Close);
            assert!(history.size_ticks().is_empty());
        }

        #[tokio::test]
        async fn return_only_requested_size_tick_types() {
            let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = broker
                .market_data_history(
                    sample_contract().id(),
                    DateTime::<Utc>::MIN_UTC,
                    &[],
                    &[TickType::Volume],
                )
                .await
                .unwrap();

            assert!(history.price_ticks().is_empty());
            assert_eq!(history.size_ticks().len(), 1);
            assert_eq!(history.size_ticks()[0].r#type(), TickType::Volume);
        }

        #[tokio::test]
        async fn distinguish_price_and_size_at_shared_tick_type() {
            let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let only_size = broker
                .market_data_history(
                    sample_contract().id(),
                    DateTime::<Utc>::MIN_UTC,
                    &[],
                    &[TickType::Last],
                )
                .await
                .unwrap();

            assert!(only_size.price_ticks().is_empty());
            assert!(
                only_size
                    .size_ticks()
                    .iter()
                    .all(|tick| tick.r#type() == TickType::Last),
            );
        }

        #[tokio::test]
        async fn return_empty_for_no_tick_types() {
            let (broker, _, price_tick_store, size_tick_store, _) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = broker
                .market_data_history(sample_contract().id(), DateTime::<Utc>::MIN_UTC, &[], &[])
                .await
                .unwrap();

            assert!(history.price_ticks().is_empty());
            assert!(history.size_ticks().is_empty());
        }
    }

    mod market_depth {
        use super::*;
        use crate::external_broker_client::ExternalBrokerClientError;
        use tokio::time::timeout;

        async fn create_broker_with_depth(
            updates: Vec<MarketDepthUpdate>,
        ) -> (Broker, Arc<StubExternalBrokerClient>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_depth_updates(updates),
            );
            let broker = Broker::try_new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            (broker, client)
        }

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (broker, _) = create_broker_with_depth(vec![]).await;

            assert_eq!(
                broker.market_depth(sample_contract().id()).await,
                Err(BrokerError::ContractNotSubscribed(sample_contract().id())),
            );
        }

        #[tokio::test]
        async fn fail_for_market_data_only_subscription() {
            let (broker, _) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                broker.market_depth(sample_contract().id()).await,
                Err(BrokerError::ContractNotSubscribed(sample_contract().id())),
            );
        }

        #[tokio::test]
        async fn return_empty_book_when_no_updates() {
            let (broker, _) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();
            yield_now().await;

            let depth = broker.market_depth(sample_contract().id()).await.unwrap();

            assert!(depth.bids().is_empty());
            assert!(depth.asks().is_empty());
        }

        #[tokio::test]
        async fn populate_book_from_inserts() {
            let time = sample_time();
            let (broker, _) = create_broker_with_depth(vec![
                MarketDepthUpdate::new(
                    MarketDepthSide::Bid,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15010, 2),
                    200,
                    Some("ARCA".into()),
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Bid,
                    MarketDepthOperation::Insert,
                    1,
                    Decimal::new(15005, 2),
                    300,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15020, 2),
                    150,
                    Some("NSDQ".into()),
                    time,
                ),
            ])
            .await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            let depth = broker.market_depth(sample_contract().id()).await.unwrap();

            assert_eq!(depth.time(), time);
            assert_eq!(depth.bids().len(), 2);
            assert_eq!(depth.bids()[0].price(), Decimal::new(15010, 2));
            assert_eq!(depth.bids()[0].market_maker(), Some("ARCA"));
            assert_eq!(depth.bids()[1].price(), Decimal::new(15005, 2));
            assert_eq!(depth.bids()[1].market_maker(), None);
            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15020, 2));
        }

        #[tokio::test]
        async fn return_full_book() {
            let (broker, _) = create_broker_with_depth(
                (0..6)
                    .map(|index| {
                        MarketDepthUpdate::new(
                            MarketDepthSide::Bid,
                            MarketDepthOperation::Insert,
                            index,
                            Decimal::new(15000 - i64::from(index), 2),
                            100,
                            None,
                            sample_time(),
                        )
                    })
                    .collect(),
            )
            .await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..8 {
                yield_now().await;
            }

            let depth = broker.market_depth(sample_contract().id()).await.unwrap();

            assert_eq!(depth.bids().len(), 6);
        }

        #[tokio::test]
        async fn apply_update_and_delete() {
            let time = sample_time();
            let (broker, _) = create_broker_with_depth(vec![
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15020, 2),
                    150,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    1,
                    Decimal::new(15025, 2),
                    250,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Update,
                    0,
                    Decimal::new(15022, 2),
                    175,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Delete,
                    1,
                    Decimal::ZERO,
                    0,
                    None,
                    time,
                ),
            ])
            .await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            let depth = broker.market_depth(sample_contract().id()).await.unwrap();

            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15022, 2));
            assert_eq!(depth.asks()[0].size(), 175);
        }

        async fn create_broker_with_depth_stream_error(
            error: ExternalBrokerClientError,
        ) -> (Broker, Arc<TransientJobProcessor>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_depth_stream_error(error),
            );
            let transient_job_processor = Arc::new(TransientJobProcessor::new());

            (
                Broker::try_new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoPriceTickStore::new(database.clone())),
                    Arc::new(TursoSizeTickStore::new(database.clone())),
                    Arc::new(TursoBarStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(
                        database.clone(),
                        timer.clone(),
                    )),
                    Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                    Arc::new(TursoNewsStore::new(database, timer.clone())),
                    transient_job_processor.clone(),
                    timer,
                    &opentelemetry::global::meter("gigi"),
                )
                .await
                .unwrap(),
                transient_job_processor,
            )
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_depth_query() {
            let (broker, _) = create_broker_with_depth_stream_error(
                ExternalBrokerClientError::new("stream broken"),
            )
            .await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                broker.market_depth(sample_contract().id()).await,
                Err(BrokerError::Client(ExternalBrokerClientError::new(
                    "stream broken",
                ))),
            );
        }

        #[tokio::test]
        async fn keep_returning_market_depth_stream_error_across_queries() {
            let (broker, _) = create_broker_with_depth_stream_error(
                ExternalBrokerClientError::new("stream broken"),
            )
            .await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            for _ in 0..3 {
                assert!(matches!(
                    broker.market_depth(sample_contract().id()).await,
                    Err(BrokerError::Client(_)),
                ));
            }
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_market_depth_stream_error() {
            let (broker, transient_job_processor) = create_broker_with_depth_stream_error(
                ExternalBrokerClientError::new("stream broken"),
            )
            .await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.market_depth(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));
            assert!(
                timeout(Duration::from_millis(50), transient_job_processor.run())
                    .await
                    .is_err(),
            );
        }

        #[tokio::test]
        async fn surface_market_depth_stream_end_as_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .close_streams_after_items(),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.market_depth(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_market_depth_stream_error() {
            let (broker, _) = create_broker_with_depth_stream_error(
                ExternalBrokerClientError::new("stream broken"),
            )
            .await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.market_depth(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            broker.market_depth(sample_contract().id()).await.unwrap();
        }

        #[tokio::test]
        async fn fail_when_client_subscription_fails() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_depth_subscription(Err(ExternalBrokerClientError::new(
                        "no entitlement",
                    ))),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            assert!(matches!(
                broker.subscribe_market_depth(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn skip_market_depth_during_market_data_subscription() {
            let (broker, client) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(client.depth_subscription_count(), 0);
        }

        #[tokio::test]
        async fn skip_market_data_during_market_depth_subscription() {
            let (broker, client) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            assert_eq!(client.subscription_count(), 0);
            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn skip_duplicate_subscription() {
            let (broker, client) = create_broker_with_depth(vec![]).await;
            let id = sample_contract().id();

            broker.subscribe_market_depth(id).await.unwrap();
            broker.subscribe_market_depth(id).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn fail_unsubscribe_for_unknown_contract() {
            let (broker, _) = create_broker_with_depth(vec![]).await;

            assert_eq!(
                broker
                    .unsubscribe_market_depth(sample_contract().id())
                    .await,
                Err(BrokerError::ContractNotSubscribed(sample_contract().id())),
            );
        }

        #[tokio::test]
        async fn fail_unsubscribe_for_market_data_only_subscription() {
            let (broker, _) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                broker
                    .unsubscribe_market_depth(sample_contract().id())
                    .await,
                Err(BrokerError::ContractNotSubscribed(sample_contract().id())),
            );
        }

        #[tokio::test]
        async fn drop_book_after_unsubscribe() {
            let (broker, _) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();
            broker
                .unsubscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            assert_eq!(
                broker.market_depth(sample_contract().id()).await,
                Err(BrokerError::ContractNotSubscribed(sample_contract().id())),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscribe() {
            let (broker, client) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();
            broker
                .unsubscribe_market_depth(sample_contract().id())
                .await
                .unwrap();
            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            assert_eq!(client.depth_subscription_count(), 2);
            broker.market_depth(sample_contract().id()).await.unwrap();
        }

        #[tokio::test]
        async fn keep_market_data_subscription_after_unsubscribe() {
            let (broker, _) = create_broker_with_depth(vec![]).await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            broker
                .subscribe_market_depth(sample_contract().id())
                .await
                .unwrap();
            broker
                .unsubscribe_market_depth(sample_contract().id())
                .await
                .unwrap();

            assert!(
                broker
                    .is_market_data_subscribed(sample_contract().id())
                    .await
            );
        }
    }

    mod news {
        use super::*;
        use crate::external_broker_client::ExternalBrokerClientError;
        use mafty::JobError;
        use tokio::time::timeout;

        fn sample_article(headline: &str) -> NewsArticle {
            NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
        }

        async fn create_broker_with_news(
            articles: Vec<NewsArticle>,
        ) -> (
            Broker,
            Arc<StubExternalBrokerClient>,
            Arc<TransientJobProcessor>,
        ) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_articles(articles),
            );
            let broker = Broker::try_new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            (broker, client, transient_job_processor)
        }

        #[tokio::test]
        async fn return_empty_buffer_after_construction() {
            let (broker, _, _) = create_broker_with_news(vec![]).await;

            assert!(
                broker
                    .news_articles(DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn buffer_received_articles() {
            let (broker, _, _) =
                create_broker_with_news(vec![sample_article("1"), sample_article("2")]).await;

            for _ in 0..4 {
                yield_now().await;
            }

            let articles = broker
                .news_articles(DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();

            assert_eq!(articles.len(), 2);
            assert_eq!(articles[0].headline(), "1");
            assert_eq!(articles[1].headline(), "2");
        }

        #[tokio::test]
        async fn subscribe_once_at_construction() {
            let (_broker, client, _) = create_broker_with_news(vec![]).await;

            assert_eq!(client.news_subscription_count(), 1);
        }

        #[tokio::test]
        async fn surface_subscription_request_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_subscription(Err(ExternalBrokerClientError::new("denied"))),
            );

            assert!(matches!(
                Broker::try_new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoPriceTickStore::new(database.clone())),
                    Arc::new(TursoSizeTickStore::new(database.clone())),
                    Arc::new(TursoBarStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(
                        database.clone(),
                        timer.clone(),
                    )),
                    Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                    Arc::new(TursoNewsStore::new(database, timer.clone())),
                    Arc::new(TransientJobProcessor::new()),
                    timer,
                    &opentelemetry::global::meter("gigi"),
                )
                .await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn propagate_stream_error_to_job_processor() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_stream_error(ExternalBrokerClientError::new("stream broken")),
            );
            let _broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            assert_eq!(
                transient_job_processor.run().await.unwrap_err(),
                JobError::Job("stream broken".into()),
            );
        }

        #[tokio::test]
        async fn skip_subscription_when_news_disabled() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .skip_news_subscription(),
            );
            let broker = Broker::try_new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            assert_eq!(client.news_subscription_count(), 0);
            assert!(
                broker
                    .news_articles(DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .is_empty(),
            );
            assert!(
                timeout(Duration::from_millis(100), transient_job_processor.run())
                    .await
                    .is_err(),
            );
        }
    }

    mod contract_news {
        use super::*;
        use crate::external_broker_client::ExternalBrokerClientError;
        use tokio::time::timeout;

        fn sample_article(headline: &str) -> NewsArticle {
            NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
        }

        async fn create_broker_with_contract_news(
            articles: Vec<NewsArticle>,
        ) -> (
            Broker,
            Arc<StubExternalBrokerClient>,
            Arc<TransientJobProcessor>,
        ) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_articles(articles),
            );
            let broker = Broker::try_new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            (broker, client, transient_job_processor)
        }

        #[tokio::test]
        async fn reject_query_before_subscription() {
            let (broker, _, _) = create_broker_with_contract_news(vec![]).await;

            assert_eq!(
                broker
                    .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await,
                Err(BrokerError::ContractNewsNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn return_empty_buffer_after_subscription() {
            let (broker, _, _) = create_broker_with_contract_news(vec![]).await;

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            assert!(
                broker
                    .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn buffer_received_articles() {
            let (broker, _, _) =
                create_broker_with_contract_news(vec![sample_article("1"), sample_article("2")])
                    .await;

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            let articles = broker
                .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();

            assert_eq!(articles.len(), 2);
            assert_eq!(articles[0].headline(), "1");
            assert_eq!(articles[1].headline(), "2");
        }

        #[tokio::test]
        async fn reuse_existing_subscription() {
            let (broker, client, _) = create_broker_with_contract_news(vec![]).await;

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();
            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            assert_eq!(client.contract_news_subscription_count(), 1);
        }

        #[tokio::test]
        async fn pass_contract_to_external_broker_client() {
            let (broker, client, _) = create_broker_with_contract_news(vec![]).await;

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            assert_eq!(client.contract_news_subscribers().await, ["AAPL"]);
        }

        #[tokio::test]
        async fn isolate_articles_from_global_feed() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_articles(vec![sample_article("global")])
                    .enqueue_contract_news_articles(vec![sample_article("scoped")]),
            );
            let broker = Broker::try_new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..8 {
                yield_now().await;
            }

            assert_eq!(
                broker
                    .news_articles(DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .iter()
                    .map(NewsArticle::headline)
                    .collect::<Vec<_>>(),
                ["global"],
            );
            assert_eq!(
                broker
                    .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .iter()
                    .map(NewsArticle::headline)
                    .collect::<Vec<_>>(),
                ["scoped"],
            );
        }

        #[tokio::test]
        async fn surface_subscription_request_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_subscription(Err(ExternalBrokerClientError::new(
                        "denied",
                    ))),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            assert!(matches!(
                broker.subscribe_contract_news(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn surface_stream_error_on_query() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                        "stream broken",
                    )),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker
                    .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                        "stream broken",
                    )),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker
                    .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await,
                Err(BrokerError::Client(_)),
            ));

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            assert!(
                broker
                    .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                        "stream broken",
                    )),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker
                    .contract_news_articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await,
                Err(BrokerError::Client(_)),
            ));
            assert!(
                timeout(Duration::from_millis(50), transient_job_processor.run())
                    .await
                    .is_err(),
            );
        }
    }

    mod submit_order {
        use super::*;
        use crate::{
            external_broker_client::ExternalBrokerClientError,
            external_order_store::ExternalOrderStore,
        };

        fn sample_order_value() -> OrderValue {
            OrderValue::new(
                sample_contract().id(),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(15000, 2),
                },
                Decimal::new(5, 0),
                TimeInForce::FillOrKill,
            )
        }

        async fn create_broker_with_client(
            client: Arc<StubExternalBrokerClient>,
        ) -> (Broker, Arc<TursoTradeStore>, Arc<TursoExternalOrderStore>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
            let external_order_store = Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                timer.clone(),
            ));

            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                external_order_store.clone(),
                trade_store.clone(),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            (broker, trade_store, external_order_store)
        }

        #[tokio::test]
        async fn delegate_to_external_broker_client() {
            let (broker, client, ..) = create_broker().await;

            broker
                .submit_order(
                    &sample_order_value(),
                    "delegating to broker client",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn persist_created_order() {
            let (broker, _, _, _, trade_store) = create_broker().await;

            let order = broker
                .submit_order(&sample_order_value(), "persisting an order", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(
                trade_store
                    .order_result(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .0
                    .id(),
                order.id(),
            );
        }

        #[tokio::test]
        async fn persist_external_order() {
            let (broker, _, external_order_store) = create_broker_with_client(Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]),
            ))
            .await;

            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "persisting an external order",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(
                external_order_store
                    .get(order.id())
                    .await
                    .unwrap()
                    .unwrap()
                    .id(),
                "stub-1",
            );
        }

        #[tokio::test]
        async fn propagate_submission_failure() {
            let (broker, ..) = create_broker_with_client(Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected"))),
            ))
            .await;

            assert!(matches!(
                broker
                    .submit_order(&sample_order_value(), "expecting rejection", LIVE_ACCOUNT)
                    .await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn record_failure_result_on_submission_failure() {
            let (broker, trade_store, _) = create_broker_with_client(Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected"))),
            ))
            .await;

            broker
                .submit_order(&sample_order_value(), "expecting rejection", LIVE_ACCOUNT)
                .await
                .unwrap_err();

            let results = trade_store
                .order_results(
                    Utc::now() - chrono::Duration::days(1),
                    Utc::now() + chrono::Duration::days(1),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(results.len(), 1);
            assert!(results[0].1.is_err());
        }
    }

    mod analyze_order {
        use super::*;
        use crate::external_broker_client::ExternalBrokerClientError;
        use mafty::OrderAnalysis;

        fn sample_order_value() -> OrderValue {
            OrderValue::new(
                sample_contract().id(),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(15000, 2),
                },
                Decimal::new(5, 0),
                TimeInForce::FillOrKill,
            )
        }

        #[tokio::test]
        async fn delegate_to_external_broker_client() {
            let (broker, client, ..) = create_broker().await;

            broker
                .analyze_order(&sample_order_value(), LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(client.analyzed_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn resolve_with_zero_commission_by_default() {
            let (broker, ..) = create_broker().await;

            assert_eq!(
                broker
                    .analyze_order(&sample_order_value(), LIVE_ACCOUNT)
                    .await
                    .unwrap(),
                OrderAnalysis::new(Decimal::ZERO, Currency::Usd),
            );
        }

        #[tokio::test]
        async fn resolve_with_enqueued_value() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_analysis(Ok(OrderAnalysis::new(Decimal::new(125, 2), Currency::Usd))),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            assert_eq!(
                broker
                    .analyze_order(&sample_order_value(), LIVE_ACCOUNT)
                    .await
                    .unwrap(),
                OrderAnalysis::new(Decimal::new(125, 2), Currency::Usd),
            );
        }

        #[tokio::test]
        async fn propagate_failure() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_analysis(Err(ExternalBrokerClientError::new(
                        "rejected: insufficient funds",
                    ))),
            );
            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            assert!(matches!(
                broker
                    .analyze_order(&sample_order_value(), LIVE_ACCOUNT)
                    .await,
                Err(BrokerError::Client(_)),
            ));
        }
    }

    mod cancel_order {
        use super::*;
        use crate::external_broker_client::ExternalBrokerClientError;

        fn sample_order_value() -> OrderValue {
            OrderValue::new(
                sample_contract().id(),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(15000, 2),
                },
                Decimal::new(5, 0),
                TimeInForce::FillOrKill,
            )
        }

        async fn create_broker_with_client(
            client: Arc<StubExternalBrokerClient>,
        ) -> (Broker, Arc<TursoTradeStore>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));

            let broker = Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                trade_store.clone(),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            (broker, trade_store)
        }

        #[tokio::test]
        async fn delegate_to_external_broker_client() {
            let (broker, client, ..) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            broker.cancel_order(order.id(), LIVE_ACCOUNT).await.unwrap();

            assert_eq!(client.cancelled_orders().await, vec!["stub-1".to_owned()]);
        }

        #[tokio::test]
        async fn fail_for_unknown_order() {
            let (broker, ..) = create_broker().await;
            let order_id = Uuid::now_v7();

            assert_eq!(
                broker.cancel_order(order_id, LIVE_ACCOUNT).await,
                Err(BrokerError::OrderNotFound(order_id)),
            );
        }

        #[tokio::test]
        async fn fail_for_completed_order() {
            let (broker, _, _, _, trade_store) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            trade_store
                .update_order_result(order.id(), &Err("already filled".into()))
                .await
                .unwrap();

            assert_eq!(
                broker.cancel_order(order.id(), LIVE_ACCOUNT).await,
                Err(BrokerError::OrderAlreadyCompleted(order.id())),
            );
        }

        #[tokio::test]
        async fn fail_for_other_account() {
            let (broker, client, ..) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(
                broker.cancel_order(order.id(), PAPER_ACCOUNT).await,
                Err(BrokerError::OrderNotFound(order.id())),
            );
            assert!(client.cancelled_orders().await.is_empty());
        }

        #[tokio::test]
        async fn fail_for_other_account_with_completed_order() {
            let (broker, client, _, _, trade_store) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            trade_store
                .update_order_result(order.id(), &Err("already filled".into()))
                .await
                .unwrap();

            assert_eq!(
                broker.cancel_order(order.id(), PAPER_ACCOUNT).await,
                Err(BrokerError::OrderNotFound(order.id())),
            );
            assert!(client.cancelled_orders().await.is_empty());
        }

        #[tokio::test]
        async fn propagate_client_failure() {
            let (broker, _) = create_broker_with_client(Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_cancellation(Err(ExternalBrokerClientError::new("rejected"))),
            ))
            .await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert!(matches!(
                broker.cancel_order(order.id(), LIVE_ACCOUNT).await,
                Err(BrokerError::Client(_)),
            ));
        }
    }

    mod process_order_results {
        use super::*;
        use crate::{
            external_broker_client::{ExternalBrokerClientError, ExternalOrder, OrderResultEntry},
            external_order_store::ExternalOrderStore,
        };
        use mafty::BrokerKind;

        fn metrics() -> Metrics {
            Metrics::new(&opentelemetry::global::meter("gigi"))
        }

        #[expect(clippy::inconsistent_digit_grouping)]
        fn sample_fulfillment() -> OrderFulfillment {
            OrderFulfillment::new(
                Decimal::new(150_25, 2),
                Decimal::new(1, 0),
                Decimal::new(1_25, 2),
                Currency::Usd,
            )
        }

        async fn register_external_order(
            trade_store: &TursoTradeStore,
            external_order_store: &TursoExternalOrderStore,
            external_id: &str,
        ) -> Uuid {
            let order = trade_store
                .create_order(
                    &OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(1, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "registering for external order lookup",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            external_order_store
                .create(
                    order.id(),
                    &ExternalOrder::new(
                        external_id.into(),
                        BrokerKind::Stub,
                        serde_json::Value::Null,
                    ),
                )
                .await
                .unwrap();

            order.id()
        }

        #[tokio::test]
        async fn persist_fulfillment_result() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let contract_store = TursoContractStore::new(database.clone());
            let trade_store = TursoTradeStore::new(database.clone(), timer.clone());
            let external_order_store =
                TursoExternalOrderStore::new(database.clone(), timer.clone());
            let order_id =
                register_external_order(&trade_store, &external_order_store, "ext-1").await;
            let client = StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                .close_streams_after_items()
                .enqueue_order_result(Ok(OrderResultEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "ext-1".into(),
                    result: Ok(sample_fulfillment()),
                }));
            let stream = client.order_results().await.unwrap();

            assert_eq!(
                process_order_results(
                    &contract_store,
                    &external_order_store,
                    &trade_store,
                    &metrics(),
                    stream,
                )
                .await,
                Err(BrokerError::OrderResultStreamEnded),
            );
            assert_eq!(
                trade_store
                    .order_result(order_id, LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                Some(Ok(sample_fulfillment())),
            );
        }

        #[tokio::test]
        async fn persist_failure_result() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let contract_store = TursoContractStore::new(database.clone());
            let trade_store = TursoTradeStore::new(database.clone(), timer.clone());
            let external_order_store =
                TursoExternalOrderStore::new(database.clone(), timer.clone());
            let order_id =
                register_external_order(&trade_store, &external_order_store, "ext-2").await;
            let client = StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                .close_streams_after_items()
                .enqueue_order_result(Ok(OrderResultEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "ext-2".into(),
                    result: Err("rejected".into()),
                }));
            let stream = client.order_results().await.unwrap();

            process_order_results(
                &contract_store,
                &external_order_store,
                &trade_store,
                &metrics(),
                stream,
            )
            .await
            .unwrap_err();

            assert_eq!(
                trade_store
                    .order_result(order_id, LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                Some(Err("rejected".into())),
            );
        }

        #[tokio::test]
        async fn retry_until_external_id_resolves() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let contract_store = TursoContractStore::new(database.clone());
            let trade_store = TursoTradeStore::new(database.clone(), timer.clone());
            let external_order_store =
                TursoExternalOrderStore::new(database.clone(), timer.clone());
            let client = StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                .close_streams_after_items()
                .enqueue_order_result(Ok(OrderResultEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "delayed".into(),
                    result: Ok(sample_fulfillment()),
                }));
            let metrics = metrics();
            let stream = client.order_results().await.unwrap();

            let (result, order_id) = tokio::join!(
                process_order_results(
                    &contract_store,
                    &external_order_store,
                    &trade_store,
                    &metrics,
                    stream,
                ),
                async {
                    sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL / 2).await;
                    register_external_order(&trade_store, &external_order_store, "delayed").await
                },
            );

            assert_eq!(result, Err(BrokerError::OrderResultStreamEnded));
            assert_eq!(
                trade_store
                    .order_result(order_id, LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                Some(Ok(sample_fulfillment())),
            );
        }

        #[tokio::test]
        async fn fail_for_unresolvable_external_id() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let contract_store = TursoContractStore::new(database.clone());
            let trade_store = TursoTradeStore::new(database.clone(), timer.clone());
            let external_order_store =
                TursoExternalOrderStore::new(database.clone(), timer.clone());
            let client = StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                .enqueue_order_result(Ok(OrderResultEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "missing".into(),
                    result: Ok(sample_fulfillment()),
                }));
            let stream = client.order_results().await.unwrap();

            assert_eq!(
                process_order_results(
                    &contract_store,
                    &external_order_store,
                    &trade_store,
                    &metrics(),
                    stream,
                )
                .await,
                Err(BrokerError::ExternalOrderNotFound("missing".into())),
            );
        }

        #[tokio::test]
        async fn propagate_client_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let contract_store = TursoContractStore::new(database.clone());
            let trade_store = TursoTradeStore::new(database.clone(), timer.clone());
            let external_order_store =
                TursoExternalOrderStore::new(database.clone(), timer.clone());
            let client = StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                .enqueue_order_result(Err(ExternalBrokerClientError::new("connection lost")));
            let stream = client.order_results().await.unwrap();

            assert!(matches!(
                process_order_results(
                    &contract_store,
                    &external_order_store,
                    &trade_store,
                    &metrics(),
                    stream,
                )
                .await,
                Err(BrokerError::Client(_)),
            ));
        }
    }

    mod routing {
        use super::*;

        fn sample_order_value() -> OrderValue {
            OrderValue::new(
                sample_contract().id(),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(1, 0),
                TimeInForce::FillOrKill,
            )
        }

        fn multi_account_client() -> StubExternalBrokerClient {
            StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                .with_account(LIVE_ACCOUNT)
                .with_paper_account(PAPER_ACCOUNT)
        }

        async fn create_broker_with_client(client: Arc<StubExternalBrokerClient>) -> Broker {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());

            Broker::try_new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap()
        }

        #[tokio::test]
        async fn route_paper_order_to_paper_account() {
            let client = Arc::new(multi_account_client());
            let broker = create_broker_with_client(client.clone()).await;

            broker
                .submit_order(&sample_order_value(), "paper order", PAPER_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(client.submitted_orders_for(PAPER_ACCOUNT).await.len(), 1);
            assert!(client.submitted_orders_for(LIVE_ACCOUNT).await.is_empty());
        }

        #[tokio::test]
        async fn route_live_order_to_live_account() {
            let client = Arc::new(multi_account_client());
            let broker = create_broker_with_client(client.clone()).await;

            broker
                .submit_order(&sample_order_value(), "live order", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(client.submitted_orders_for(LIVE_ACCOUNT).await.len(), 1);
            assert!(client.submitted_orders_for(PAPER_ACCOUNT).await.is_empty());
        }

        #[tokio::test]
        async fn cancel_routes_to_paper_account() {
            let client = Arc::new(multi_account_client());
            let broker = create_broker_with_client(client.clone()).await;

            let order = broker
                .submit_order(&sample_order_value(), "paper order", PAPER_ACCOUNT)
                .await
                .unwrap();
            broker
                .cancel_order(order.id(), PAPER_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(client.cancelled_orders_for(PAPER_ACCOUNT).await.len(), 1);
            assert!(client.cancelled_orders_for(LIVE_ACCOUNT).await.is_empty());
        }

        #[tokio::test]
        async fn cancel_routes_to_live_account() {
            let client = Arc::new(multi_account_client());
            let broker = create_broker_with_client(client.clone()).await;

            let order = broker
                .submit_order(&sample_order_value(), "live order", LIVE_ACCOUNT)
                .await
                .unwrap();
            broker.cancel_order(order.id(), LIVE_ACCOUNT).await.unwrap();

            assert_eq!(client.cancelled_orders_for(LIVE_ACCOUNT).await.len(), 1);
            assert!(client.cancelled_orders_for(PAPER_ACCOUNT).await.is_empty());
        }

        #[tokio::test]
        async fn reject_order_for_unknown_account() {
            let client = Arc::new(multi_account_client());
            let broker = create_broker_with_client(client.clone()).await;
            let account = Uuid::from_u128(99);

            assert_eq!(
                broker
                    .submit_order(&sample_order_value(), "unknown account", account)
                    .await
                    .unwrap_err(),
                BrokerError::AccountNotFound(account),
            );
            assert!(client.submitted_orders().await.is_empty());
        }

        #[tokio::test]
        async fn reject_is_paper_for_unknown_account() {
            let broker = create_broker_with_client(Arc::new(multi_account_client())).await;
            let account = Uuid::from_u128(99);

            assert_eq!(
                broker.is_paper(account),
                Err(BrokerError::AccountNotFound(account)),
            );
        }

        #[tokio::test]
        async fn tag_order_metrics_with_account() {
            let broker = create_broker_with_client(Arc::new(multi_account_client())).await;
            let order = broker
                .submit_order(&sample_order_value(), "paper order", PAPER_ACCOUNT)
                .await
                .unwrap();

            assert!(
                order_attributes(&sample_contract(), &order, PAPER_ACCOUNT)
                    .contains(&KeyValue::new("account", PAPER_ACCOUNT.to_string())),
            );
        }
    }

    mod queries {
        use super::*;

        fn sample_order_value() -> OrderValue {
            OrderValue::new(
                sample_contract().id(),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(1, 0),
                TimeInForce::FillOrKill,
            )
        }

        #[tokio::test]
        async fn return_order_result_by_id() {
            let (broker, _, _, _, trade_store) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(
                broker
                    .order_result(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .0
                    .id(),
                order.id(),
            );
        }

        #[tokio::test]
        async fn return_no_order_result_for_unknown_id() {
            let (broker, ..) = create_broker().await;

            assert!(
                broker
                    .order_result(Uuid::now_v7(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn return_no_order_result_for_other_account() {
            let (broker, _, _, _, trade_store) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(
                broker
                    .order_result(order.id(), PAPER_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn list_order_results_within_range() {
            let (broker, _, _, _, trade_store) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            trade_store
                .update_order_result(
                    order.id(),
                    &Ok(OrderFulfillment::new(
                        Decimal::new(1, 0),
                        Decimal::new(1, 0),
                        Decimal::ZERO,
                        Currency::Usd,
                    )),
                )
                .await
                .unwrap();

            let results = broker
                .order_results(
                    Utc::now() - chrono::Duration::days(1),
                    Utc::now() + chrono::Duration::days(1),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(results.len(), 1);
            assert_eq!(results[0].0.id(), order.id());
        }
    }

    #[tokio::test]
    async fn subscribe_persists_ticks() {
        let database = create_database_with_sample_contract().await;
        let price_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        let ticks = vec![TickSet::new(
            vec![Tick::new(
                TickType::Close,
                Decimal::new(15100, 2),
                sample_time(),
            )],
            vec![Tick::new(TickType::Volume, 500_000u64, sample_time())],
        )];

        let broker = Broker::try_new(
            Arc::new(StubExternalBrokerClient::new(
                sample_cash(),
                sample_positions(),
                ticks,
            )),
            Arc::new(TursoContractStore::new(database.clone())),
            price_store.clone(),
            size_store.clone(),
            Arc::new(TursoBarStore::new(database.clone())),
            Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            Arc::new(TursoTradeStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
            Arc::new(TransientJobProcessor::new()),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("gigi"),
        )
        .await
        .unwrap();

        broker
            .subscribe_market_data(&[sample_contract().id()].into())
            .await
            .unwrap();
        yield_now().await;

        let id = sample_contract().id();

        let price_ticks = price_store
            .latest(id, DateTime::<Utc>::MIN_UTC)
            .await
            .unwrap();

        assert_eq!(price_ticks.len(), 1);
        assert_eq!(price_ticks[0].r#type(), TickType::Close);

        let size_ticks = size_store
            .latest(id, DateTime::<Utc>::MIN_UTC)
            .await
            .unwrap();

        assert_eq!(size_ticks.len(), 1);
        assert_eq!(size_ticks[0].r#type(), TickType::Volume);
    }

    #[tokio::test]
    async fn skip_duplicate_subscription() {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(StubExternalBrokerClient::new(
            sample_cash(),
            sample_positions(),
            vec![],
        ));
        let broker = Broker::try_new(
            client.clone(),
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoPriceTickStore::new(database.clone())),
            Arc::new(TursoSizeTickStore::new(database.clone())),
            Arc::new(TursoBarStore::new(database.clone())),
            Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            Arc::new(TursoTradeStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
            Arc::new(TransientJobProcessor::new()),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("gigi"),
        )
        .await
        .unwrap();

        let ids = [sample_contract().id()].into();

        broker.subscribe_market_data(&ids).await.unwrap();
        broker.subscribe_market_data(&ids).await.unwrap();

        assert_eq!(client.subscription_count(), 1);
    }

    mod is_market_data_subscribed {
        use super::*;

        #[tokio::test]
        async fn return_false_initially() {
            let (broker, ..) = create_broker().await;

            assert!(
                !broker
                    .is_market_data_subscribed(sample_contract().id())
                    .await
            );
        }

        #[tokio::test]
        async fn return_true_after_subscription() {
            let (broker, ..) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(
                broker
                    .is_market_data_subscribed(sample_contract().id())
                    .await
            );
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (broker, ..) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(!broker.is_market_data_subscribed(ContractId::new(999)).await);
        }
    }

    mod subscribed_contracts {
        use super::*;

        #[tokio::test]
        async fn list_nothing_initially() {
            let (broker, ..) = create_broker().await;

            assert_eq!(broker.subscribed_contracts().await.unwrap(), vec![]);
        }

        #[tokio::test]
        async fn list_after_subscription() {
            let (broker, ..) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                broker.subscribed_contracts().await.unwrap(),
                vec![sample_contract()],
            );
        }
    }

    mod get_contract {
        use super::*;

        #[tokio::test]
        async fn get_by_id() {
            let (broker, ..) = create_broker().await;

            assert_eq!(
                broker.get_contract(sample_contract().id()).await.unwrap(),
                sample_contract(),
            );
        }

        #[tokio::test]
        async fn fail_for_unknown_id() {
            let (broker, ..) = create_broker().await;

            assert!(broker.get_contract(ContractId::new(999)).await.is_err());
        }
    }

    mod portfolio {
        use super::*;

        #[tokio::test]
        #[expect(clippy::inconsistent_digit_grouping)]
        async fn delegate() {
            let (broker, ..) = create_broker().await;
            let portfolio = broker.portfolio(LIVE_ACCOUNT).await.unwrap();

            assert_eq!(
                portfolio.cash()[&Currency::Usd],
                Decimal::new(100_000_00, 2),
            );
            assert_eq!(portfolio.positions().len(), 1);
            assert_eq!(
                portfolio
                    .position(sample_contract().id())
                    .unwrap()
                    .quantity(),
                Decimal::new(10, 0),
            );
        }

        #[tokio::test]
        async fn register_unknown_contract() {
            let database = create_test_database().await;
            let contract_store = Arc::new(TursoContractStore::new(database.clone()));
            let broker = Broker::try_new(
                Arc::new(StubExternalBrokerClient::new(
                    sample_cash(),
                    [(
                        ContractValue::new("MSFT".into(), Currency::Usd, "SMART".into()),
                        Position::new(Decimal::new(7, 0), Decimal::new(30_000, 2)),
                    )]
                    .into(),
                    vec![],
                )),
                contract_store.clone(),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
                Arc::new(TransientJobProcessor::new()),
                Arc::new(ClockTimer::new()),
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            assert!(
                contract_store
                    .find(&ContractValue::new(
                        "MSFT".into(),
                        Currency::Usd,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap()
                    .is_none()
            );

            let portfolio = broker.portfolio(LIVE_ACCOUNT).await.unwrap();
            let contract = contract_store
                .find(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                portfolio.position(contract.id()).unwrap().quantity(),
                Decimal::new(7, 0),
            );
            assert_eq!(
                portfolio.position(contract.id()).unwrap().average_cost(),
                Decimal::new(30_000, 2),
            );
        }
    }

    mod contracts {
        use super::*;

        #[tokio::test]
        async fn return_existing() {
            let (broker, ..) = create_broker().await;

            assert_eq!(
                broker
                    .contracts("AAPL", Currency::Usd, Some("SMART"))
                    .await
                    .unwrap(),
                vec![sample_contract()],
            );
        }

        #[tokio::test]
        async fn register_missing() {
            let database = create_test_database().await;
            let contract_store = Arc::new(TursoContractStore::new(database.clone()));
            let broker = Broker::try_new(
                Arc::new(StubExternalBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                contract_store.clone(),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
                Arc::new(TransientJobProcessor::new()),
                Arc::new(ClockTimer::new()),
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();

            let contracts = broker
                .contracts("MSFT", Currency::Usd, Some("SMART"))
                .await
                .unwrap();

            assert_eq!(contracts.len(), 1);
            assert_eq!(contracts[0].symbol(), "MSFT");
            assert_eq!(contracts[0].currency(), Currency::Usd);
            assert_eq!(contracts[0].exchange(), "SMART");
            assert_eq!(
                contract_store
                    .find(&ContractValue::new(
                        "MSFT".into(),
                        Currency::Usd,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap()
                    .unwrap(),
                contracts[0],
            );
        }
    }

    mod bar_persistence {
        use super::*;

        fn last_tick(price: i64, time: DateTime<Utc>) -> Tick<Decimal> {
            Tick::new(TickType::Last, Decimal::new(price, 0), time)
        }

        fn last_size(size: u64, time: DateTime<Utc>) -> Tick<u64> {
            Tick::new(TickType::Last, size, time)
        }

        async fn create_broker_with_tick_sets(
            database: Database,
            tick_sets: Vec<TickSet>,
        ) -> (Broker, Arc<TursoBarStore>) {
            let timer = Arc::new(ClockTimer::new());
            let bar_store = Arc::new(TursoBarStore::new(database.clone()));
            let broker = Broker::try_new(
                Arc::new(StubExternalBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    tick_sets,
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                bar_store.clone(),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("gigi"),
            )
            .await
            .unwrap();
            (broker, bar_store)
        }

        #[tokio::test]
        async fn persist_bar_on_bucket_rollover() {
            let database = create_database_with_sample_contract().await;
            let day_one = DateTime::parse_from_rfc3339("2026-05-19T14:30:00Z")
                .unwrap()
                .into();
            let day_two = DateTime::parse_from_rfc3339("2026-05-20T14:30:00Z")
                .unwrap()
                .into();
            let (broker, bar_store) = create_broker_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, day_one), last_tick(110, day_two)],
                    vec![last_size(5, day_one), last_size(3, day_two)],
                )],
            )
            .await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            let bars = bar_store
                .history(
                    sample_contract().id(),
                    BAR_INTERVAL,
                    DateTime::<Utc>::MIN_UTC,
                )
                .await
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(
                bars[0].opened_at(),
                DateTime::parse_from_rfc3339("2026-05-19T00:00:00Z")
                    .unwrap()
                    .to_utc(),
            );
            assert_eq!(bars[0].close(), Decimal::new(100, 0));
            assert_eq!(bars[0].volume(), 5);
            assert_eq!(bars[0].trade_count(), 1);
        }

        #[tokio::test]
        async fn persist_carry_forward_bars_for_empty_buckets() {
            let database = create_database_with_sample_contract().await;
            let day_one = DateTime::parse_from_rfc3339("2026-05-19T14:30:00Z")
                .unwrap()
                .into();
            let day_four = DateTime::parse_from_rfc3339("2026-05-22T14:30:00Z")
                .unwrap()
                .into();
            let (broker, bar_store) = create_broker_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, day_one), last_tick(110, day_four)],
                    vec![last_size(5, day_one), last_size(7, day_four)],
                )],
            )
            .await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            let bars = bar_store
                .history(
                    sample_contract().id(),
                    BAR_INTERVAL,
                    DateTime::<Utc>::MIN_UTC,
                )
                .await
                .unwrap();

            assert_eq!(bars.len(), 3);
            assert_eq!(bars[0].close(), Decimal::new(100, 0));
            assert_eq!(bars[0].volume(), 5);
            assert_eq!(bars[1].volume(), 0);
            assert_eq!(bars[1].close(), Decimal::new(100, 0));
            assert_eq!(bars[2].volume(), 0);
            assert_eq!(bars[2].close(), Decimal::new(100, 0));
        }
    }
}
