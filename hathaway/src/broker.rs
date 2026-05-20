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
    Contract, ContractId, ContractValue, Currency, MarketData, MarketDataHistory, MarketDepth,
    NewsArticle, Order, OrderAnalysis, OrderFulfillment, OrderValue, Portfolio, Tick, TickType,
    broker_client::{BrokerClient, BrokerClientError},
    contract_store::ContractStore,
    external_order_store::ExternalOrderStore,
    job::TransientJobProcessor,
    news_store::NewsStore,
    price_tick_store::PriceTickStore,
    size_tick_store::SizeTickStore,
    timer::Timer,
};
use alloc::{collections::BTreeSet, sync::Arc};
use chrono::{DateTime, Utc};
use core::time::Duration;
use futures::{Stream, StreamExt, future::try_join_all, stream};
use rust_decimal::Decimal;
use scc::{HashMap, hash_map::Entry};
use tokio::{spawn, sync::Mutex, time::sleep, try_join};
use tracing::{info, warn};
use uuid::Uuid;

const ORDER_ID_RESOLUTION_RETRY_INTERVAL: Duration = Duration::from_millis(500);
const MAX_ORDER_ID_RESOLUTION_RETRY_COUNT: usize = 5;
const MARKET_DEPTH_LEVELS: usize = 20;
const SUBSCRIPTION_STREAM_ENDED_MESSAGE: &str = "subscription stream ended";

/// A broker.
pub struct Broker {
    client: Arc<dyn BrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
    size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
    external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
    news_store: Arc<dyn NewsStore + Send + Sync>,
    transient_job_processor: Arc<TransientJobProcessor>,
    timer: Arc<dyn Timer + Send + Sync>,
    market_data_subscriptions: Arc<HashMap<ContractId, MarketDataSubscription>>,
    market_depth_subscriptions: Arc<HashMap<ContractId, MarketDepthSubscription>>,
    news_subscription: Arc<Mutex<Option<NewsSubscription>>>,
    contract_news_subscriptions: Arc<HashMap<ContractId, NewsSubscription>>,
}

impl Broker {
    /// Creates a broker.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Arc<dyn BrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
        size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
        external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
        news_store: Arc<dyn NewsStore + Send + Sync>,
        transient_job_processor: Arc<TransientJobProcessor>,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Self {
        Self {
            client,
            contract_store,
            price_tick_store,
            size_tick_store,
            external_order_store,
            news_store,
            transient_job_processor,
            timer,
            market_data_subscriptions: Default::default(),
            market_depth_subscriptions: Default::default(),
            news_subscription: Default::default(),
            contract_news_subscriptions: Default::default(),
        }
    }

    /// Returns `true` if the broker account is a paper trading account.
    pub fn paper(&self) -> bool {
        self.client.paper()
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
    pub async fn is_subscribed(&self, contract_id: ContractId) -> bool {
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
            let consumer = spawn(async move {
                let error = loop {
                    match stream.next().await {
                        Some(Ok(ticks)) => {
                            price_tick_store.create(contract_id, ticks.prices()).await?;
                            size_tick_store.create(contract_id, ticks.sizes()).await?;
                        }
                        Some(Err(error)) => break error,
                        None => break BrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE),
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
                    None => break BrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE),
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

    /// Subscribes to news.
    // TODO Refactor this.
    pub async fn subscribe_news(&self) -> Result<(), BrokerError> {
        let mut guard = self.news_subscription.lock().await;

        if guard
            .as_ref()
            .is_some_and(|subscription| subscription.error().is_none())
        {
            return Ok(());
        }

        *guard = None;

        let mut stream = self.client.subscribe_news().await?;

        *guard = Some(NewsSubscription::new(self.timer.now().await));

        let subscription = self.news_subscription.clone();
        let news_store = self.news_store.clone();
        let consumer = spawn(async move {
            let error = loop {
                match stream.next().await {
                    Some(Ok(article)) => {
                        news_store.create(&article).await?;
                    }
                    Some(Err(error)) => break error,
                    None => break BrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE),
                }
            };

            if let Some(subscription) = subscription.lock().await.as_mut() {
                subscription.set_error(error);
            }

            Ok::<_, BrokerError>(())
        });

        if let Some(subscription) = guard.as_mut() {
            subscription.set_handle(consumer.abort_handle());
        }

        drop(guard);

        self.transient_job_processor.spawn(async move {
            match consumer.await {
                Ok(result) => result,
                Err(error) if error.is_cancelled() => Ok(()),
                Err(error) => Err(error.into()),
            }
        })?;

        Ok(())
    }

    /// Returns news articles.
    // TODO Add the `since` parameter.
    pub async fn news_articles(&self) -> Result<Vec<NewsArticle>, BrokerError> {
        // TODO Refactor this.
        let since = self
            .news_subscription
            .lock()
            .await
            .as_ref()
            .ok_or(BrokerError::NewsNotSubscribed)
            .and_then(|subscription| match subscription.error() {
                Some(error) => Err(error.clone().into()),
                None => Ok(subscription.subscribed_at()),
            })?;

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
        let mut occupied = entry.insert_entry(NewsSubscription::new(self.timer.now().await));

        let subscriptions = self.contract_news_subscriptions.clone();
        let news_store = self.news_store.clone();
        let consumer = spawn(async move {
            let error = loop {
                match stream.next().await {
                    Some(Ok(article)) => {
                        news_store
                            .create_for_contract(contract_id, &article)
                            .await?;
                    }
                    Some(Err(error)) => break error,
                    None => break BrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE),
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

    /// Returns news articles.
    // TODO Add the `since` parameter.
    pub async fn contract_news_articles(
        &self,
        contract_id: ContractId,
    ) -> Result<Vec<NewsArticle>, BrokerError> {
        let since = self
            .contract_news_subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.error().cloned().map_or_else(
                    || Ok(subscription.subscribed_at()),
                    |error| Err(BrokerError::from(error)),
                )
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
    pub async fn portfolio(&self) -> Result<Portfolio, BrokerError> {
        let (cash, positions) = try_join!(self.client.cash(), self.client.positions())?;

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
    pub async fn submit_order(&self, order: &Order) -> Result<(), BrokerError> {
        let external_order = self
            .client
            .submit_order(order, &self.contract_store.get(order.contract_id()).await?)
            .await?;

        info!(
            order_id = %order.id(),
            broker = %external_order.broker(),
            external_id = external_order.id(),
            metadata = %external_order.metadata(),
            "order submitted",
        );

        self.external_order_store
            .create(order.id(), &external_order)
            .await?;

        Ok(())
    }

    /// Returns order results.
    pub async fn order_results(
        &self,
    ) -> Result<
        impl Stream<Item = Result<(Uuid, Result<OrderFulfillment, String>), BrokerError>> + 'static,
        BrokerError,
    > {
        Ok(Box::pin(stream::unfold(
            (
                self.client.order_results().await?,
                self.external_order_store.clone(),
            ),
            |(mut subscription, external_order_store)| async move {
                Some((
                    match subscription.next().await? {
                        Ok((external_id, fulfillment)) => {
                            let mut retries = 0;

                            loop {
                                match external_order_store.resolve_id(&external_id).await {
                                    Ok(Some(id)) => break Ok((id, fulfillment)),
                                    Ok(None) => {
                                        retries += 1;

                                        if retries >= MAX_ORDER_ID_RESOLUTION_RETRY_COUNT {
                                            break Err(BrokerError::ExternalOrderNotFound(
                                                external_id,
                                            ));
                                        }

                                        sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL).await
                                    }
                                    Err(error) => break Err(error.into()),
                                }
                            }
                        }
                        // TODO Handle cancellation after partial fill.
                        Err(error) => Err(error.into()),
                    },
                    (subscription, external_order_store),
                ))
            },
        )))
    }

    /// Cancels an order.
    pub async fn cancel_order(&self, order_id: Uuid) -> Result<(), BrokerError> {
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

        self.client.cancel_order(external_order.id()).await?;

        Ok(())
    }

    /// Analyzes an order.
    pub async fn analyze_order(&self, order: &OrderValue) -> Result<OrderAnalysis, BrokerError> {
        Ok(self
            .client
            .analyze_order(order, &self.contract_store.get(order.contract_id()).await?)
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
        ClockTimer, ContractValue, Currency, MarketDepthOperation, MarketDepthSide,
        MarketDepthUpdate, OrderSide, OrderType, OrderValue, Position, TickSet, TimeInForce,
        TursoContractStore, TursoExternalOrderStore, TursoNewsStore, TursoPriceTickStore,
        TursoSizeTickStore, TursoTradeStore, broker_client::StubBrokerClient,
        store::turso::create_test_database, trade_store::TradeStore,
    };
    use alloc::collections::BTreeMap;
    use chrono::DateTime;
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
        Arc<StubBrokerClient>,
        Arc<TursoPriceTickStore>,
        Arc<TursoSizeTickStore>,
        Arc<TursoTradeStore>,
    ) {
        let database = create_database_with_sample_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let client = Arc::new(StubBrokerClient::new(
            sample_cash(),
            sample_positions(),
            vec![],
        ));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));

        (
            Broker::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                size_tick_store.clone(),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            ),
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
        use crate::broker_client::BrokerClientError;
        use tokio::time::timeout;

        async fn create_broker_with_tick_error(
            error: BrokerClientError,
        ) -> (Broker, Arc<TransientJobProcessor>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_tick_stream_error(error),
            );
            let transient_job_processor = Arc::new(TransientJobProcessor::new());

            (
                Broker::new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoPriceTickStore::new(database.clone())),
                    Arc::new(TursoSizeTickStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(
                        database.clone(),
                        timer.clone(),
                    )),
                    Arc::new(TursoNewsStore::new(database, timer.clone())),
                    transient_job_processor.clone(),
                    timer,
                ),
                transient_job_processor,
            )
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_data_query() {
            let (broker, _) =
                create_broker_with_tick_error(BrokerClientError::new("stream broken")).await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                broker.market_data(sample_contract().id()).await,
                Err(BrokerError::Client(
                    BrokerClientError::new("stream broken",)
                )),
            );
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_data_history_query() {
            let (broker, _) =
                create_broker_with_tick_error(BrokerClientError::new("stream broken")).await;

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
                Err(BrokerError::Client(
                    BrokerClientError::new("stream broken",)
                )),
            );
        }

        #[tokio::test]
        async fn keep_returning_stream_error_across_queries() {
            let (broker, _) =
                create_broker_with_tick_error(BrokerClientError::new("stream broken")).await;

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
                create_broker_with_tick_error(BrokerClientError::new("stream broken")).await;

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
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .close_streams_after_items(),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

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
                create_broker_with_tick_error(BrokerClientError::new("stream broken")).await;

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
                StubBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![TickSet::new(
                        sample_price_ticks(sample_time()),
                        sample_size_ticks(sample_time()),
                    )],
                )
                .enqueue_tick_stream_error(BrokerClientError::new("stream broken")),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                size_tick_store.clone(),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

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
        use crate::broker_client::BrokerClientError;
        use tokio::time::timeout;

        async fn create_broker_with_depth(
            updates: Vec<MarketDepthUpdate>,
        ) -> (Broker, Arc<StubBrokerClient>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_depth_updates(updates),
            );
            let broker = Broker::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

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
            error: BrokerClientError,
        ) -> (Broker, Arc<TransientJobProcessor>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_depth_stream_error(error),
            );
            let transient_job_processor = Arc::new(TransientJobProcessor::new());

            (
                Broker::new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoPriceTickStore::new(database.clone())),
                    Arc::new(TursoSizeTickStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(
                        database.clone(),
                        timer.clone(),
                    )),
                    Arc::new(TursoNewsStore::new(database, timer.clone())),
                    transient_job_processor.clone(),
                    timer,
                ),
                transient_job_processor,
            )
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_depth_query() {
            let (broker, _) =
                create_broker_with_depth_stream_error(BrokerClientError::new("stream broken"))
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
                Err(BrokerError::Client(
                    BrokerClientError::new("stream broken",)
                )),
            );
        }

        #[tokio::test]
        async fn keep_returning_market_depth_stream_error_across_queries() {
            let (broker, _) =
                create_broker_with_depth_stream_error(BrokerClientError::new("stream broken"))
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
            let (broker, transient_job_processor) =
                create_broker_with_depth_stream_error(BrokerClientError::new("stream broken"))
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
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .close_streams_after_items(),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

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
            let (broker, _) =
                create_broker_with_depth_stream_error(BrokerClientError::new("stream broken"))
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
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_depth_subscription(Err(BrokerClientError::new("no entitlement"))),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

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

            assert!(broker.is_subscribed(sample_contract().id()).await);
        }
    }

    mod news {
        use super::*;
        use crate::broker_client::BrokerClientError;
        use tokio::time::timeout;

        fn sample_article(headline: &str) -> NewsArticle {
            NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
        }

        async fn create_broker_with_news(
            articles: Vec<NewsArticle>,
        ) -> (Broker, Arc<StubBrokerClient>, Arc<TransientJobProcessor>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_articles(articles),
            );
            let broker = Broker::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
            );

            (broker, client, transient_job_processor)
        }

        #[tokio::test]
        async fn reject_query_before_subscription() {
            let (broker, _, _) = create_broker_with_news(vec![]).await;

            assert_eq!(
                broker.news_articles().await,
                Err(BrokerError::NewsNotSubscribed)
            );
        }

        #[tokio::test]
        async fn return_empty_buffer_after_subscription() {
            let (broker, _, _) = create_broker_with_news(vec![]).await;

            broker.subscribe_news().await.unwrap();

            assert!(broker.news_articles().await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn buffer_received_articles() {
            let (broker, _, _) =
                create_broker_with_news(vec![sample_article("1"), sample_article("2")]).await;

            broker.subscribe_news().await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            let articles = broker.news_articles().await.unwrap();

            assert_eq!(articles.len(), 2);
            assert_eq!(articles[0].headline(), "1");
            assert_eq!(articles[1].headline(), "2");
        }

        #[tokio::test]
        async fn reuse_existing_subscription() {
            let (broker, client, _) = create_broker_with_news(vec![]).await;

            broker.subscribe_news().await.unwrap();
            broker.subscribe_news().await.unwrap();

            assert_eq!(client.news_subscription_count(), 1);
        }

        #[tokio::test]
        async fn surface_subscription_request_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_subscription(Err(BrokerClientError::new("denied"))),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            assert!(matches!(
                broker.subscribe_news().await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn surface_stream_error_on_query() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_stream_error(BrokerClientError::new("stream broken")),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            broker.subscribe_news().await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.news_articles().await,
                Err(BrokerError::Client(_))
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_stream_error(BrokerClientError::new("stream broken")),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            broker.subscribe_news().await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.news_articles().await,
                Err(BrokerError::Client(_))
            ));

            broker.subscribe_news().await.unwrap();

            assert!(broker.news_articles().await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_stream_error(BrokerClientError::new("stream broken")),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
            );

            broker.subscribe_news().await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.news_articles().await,
                Err(BrokerError::Client(_)),
            ));
            assert!(
                timeout(Duration::from_millis(50), transient_job_processor.run())
                    .await
                    .is_err(),
            );
        }
    }

    mod contract_news {
        use super::*;
        use crate::broker_client::BrokerClientError;
        use tokio::time::timeout;

        fn sample_article(headline: &str) -> NewsArticle {
            NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
        }

        async fn create_broker_with_contract_news(
            articles: Vec<NewsArticle>,
        ) -> (Broker, Arc<StubBrokerClient>, Arc<TransientJobProcessor>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let transient_job_processor = Arc::new(TransientJobProcessor::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_articles(articles),
            );
            let broker = Broker::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
            );

            (broker, client, transient_job_processor)
        }

        #[tokio::test]
        async fn reject_query_before_subscription() {
            let (broker, _, _) = create_broker_with_contract_news(vec![]).await;

            assert_eq!(
                broker.contract_news_articles(sample_contract().id()).await,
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
                    .contract_news_articles(sample_contract().id())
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
                .contract_news_articles(sample_contract().id())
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
        async fn pass_contract_to_broker_client() {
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
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_news_articles(vec![sample_article("global")])
                    .enqueue_contract_news_articles(vec![sample_article("scoped")]),
            );
            let broker = Broker::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            broker.subscribe_news().await.unwrap();
            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..8 {
                yield_now().await;
            }

            assert_eq!(
                broker
                    .news_articles()
                    .await
                    .unwrap()
                    .iter()
                    .map(NewsArticle::headline)
                    .collect::<Vec<_>>(),
                ["global"],
            );
            assert_eq!(
                broker
                    .contract_news_articles(sample_contract().id())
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
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_subscription(Err(BrokerClientError::new("denied"))),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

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
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_stream_error(BrokerClientError::new("stream broken")),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.contract_news_articles(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_stream_error(BrokerClientError::new("stream broken")),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.contract_news_articles(sample_contract().id()).await,
                Err(BrokerError::Client(_)),
            ));

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            assert!(
                broker
                    .contract_news_articles(sample_contract().id())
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
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_contract_news_stream_error(BrokerClientError::new("stream broken")),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                transient_job_processor.clone(),
                timer,
            );

            broker
                .subscribe_contract_news(sample_contract().id())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                broker.contract_news_articles(sample_contract().id()).await,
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
        use crate::{ExternalOrderStore, broker_client::BrokerClientError};

        async fn create_test_order(trade_store: &TursoTradeStore) -> Order {
            trade_store
                .create_order(
                    &OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(15000, 2),
                        },
                        Decimal::new(5, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "delegating to broker client",
                    false,
                )
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn delegate_to_broker_client() {
            let (broker, client, _, _, trade_store) = create_broker().await;
            let order = create_test_order(&trade_store).await;

            broker.submit_order(&order).await.unwrap();

            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn persist_external_order() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(StubBrokerClient::new(
                sample_cash(),
                sample_positions(),
                vec![],
            ));
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
            let external_order_store = Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                timer.clone(),
            ));
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                external_order_store.clone(),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );
            let order = create_test_order(&trade_store).await;

            broker.submit_order(&order).await.unwrap();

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
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(BrokerClientError::new("rejected"))),
            );
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );
            let order = create_test_order(&trade_store).await;

            assert!(matches!(
                broker.submit_order(&order).await,
                Err(BrokerError::Client(_)),
            ));
        }
    }

    mod analyze_order {
        use super::*;
        use crate::{OrderAnalysis, broker_client::BrokerClientError};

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
        async fn delegate_to_broker_client() {
            let (broker, client, ..) = create_broker().await;

            broker.analyze_order(&sample_order_value()).await.unwrap();

            assert_eq!(client.analyzed_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn resolve_with_zero_commission_by_default() {
            let (broker, ..) = create_broker().await;

            assert_eq!(
                broker.analyze_order(&sample_order_value()).await.unwrap(),
                OrderAnalysis::new(Decimal::ZERO, Currency::Usd),
            );
        }

        #[tokio::test]
        async fn resolve_with_enqueued_value() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_analysis(Ok(OrderAnalysis::new(Decimal::new(125, 2), Currency::Usd))),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            assert_eq!(
                broker.analyze_order(&sample_order_value()).await.unwrap(),
                OrderAnalysis::new(Decimal::new(125, 2), Currency::Usd),
            );
        }

        #[tokio::test]
        async fn propagate_failure() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_analysis(Err(BrokerClientError::new("rejected: insufficient funds"))),
            );
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            assert!(matches!(
                broker.analyze_order(&sample_order_value()).await,
                Err(BrokerError::Client(_)),
            ));
        }
    }

    mod cancel_order {
        use super::*;
        use crate::broker_client::BrokerClientError;

        async fn submit_test_order(broker: &Broker, trade_store: &TursoTradeStore) -> Order {
            let order = trade_store
                .create_order(
                    &OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(15000, 2),
                        },
                        Decimal::new(5, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "preparing for cancellation",
                    false,
                )
                .await
                .unwrap();

            broker.submit_order(&order).await.unwrap();

            order
        }

        #[tokio::test]
        async fn delegate_to_broker_client() {
            let (broker, client, _, _, trade_store) = create_broker().await;
            let order = submit_test_order(&broker, &trade_store).await;

            broker.cancel_order(order.id()).await.unwrap();

            assert_eq!(client.cancelled_orders().await, vec!["stub-1".to_owned()]);
        }

        #[tokio::test]
        async fn fail_for_unknown_order() {
            let (broker, ..) = create_broker().await;
            let order_id = Uuid::now_v7();

            assert_eq!(
                broker.cancel_order(order_id).await,
                Err(BrokerError::OrderNotFound(order_id)),
            );
        }

        #[tokio::test]
        async fn propagate_client_failure() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_cancellation(Err(BrokerClientError::new("rejected"))),
            );
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );
            let order = submit_test_order(&broker, &trade_store).await;

            assert!(matches!(
                broker.cancel_order(order.id()).await,
                Err(BrokerError::Client(_)),
            ));
        }
    }

    mod order_results {
        use super::*;
        use crate::{
            BrokerKind, ExternalOrder, ExternalOrderStore, broker_client::BrokerClientError,
        };

        async fn create_broker_with_client(
            client: Arc<StubBrokerClient>,
        ) -> (Broker, Arc<TursoTradeStore>, Arc<TursoExternalOrderStore>) {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
            let external_order_store = Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                timer.clone(),
            ));

            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                external_order_store.clone(),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            );

            (broker, trade_store, external_order_store)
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
                    false,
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
        async fn return_empty_stream_by_default() {
            let (broker, ..) = create_broker().await;

            assert!(broker.order_results().await.unwrap().next().await.is_none());
        }

        #[tokio::test]
        async fn resolve_external_id_to_internal_id() {
            let fulfillment = OrderFulfillment::new(
                Decimal::new(150_25, 2),
                Decimal::new(1, 0),
                Decimal::new(1_25, 2),
                Currency::Usd,
            );
            let (broker, trade_store, external_order_store) = create_broker_with_client(Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_order_result(Ok(("ext-1".into(), Ok(fulfillment.clone())))),
            ))
            .await;
            let order_id =
                register_external_order(&trade_store, &external_order_store, "ext-1").await;

            let mut stream = broker.order_results().await.unwrap();

            assert_eq!(
                stream.next().await.unwrap().unwrap(),
                (order_id, Ok(fulfillment)),
            );
            assert!(stream.next().await.is_none());
        }

        #[tokio::test]
        async fn resolve_failure_result() {
            let (broker, trade_store, external_order_store) = create_broker_with_client(Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_order_result(Ok(("ext-2".into(), Err("rejected".into())))),
            ))
            .await;
            let order_id =
                register_external_order(&trade_store, &external_order_store, "ext-2").await;

            assert_eq!(
                broker
                    .order_results()
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap(),
                (order_id, Err("rejected".into())),
            );
        }

        #[tokio::test]
        async fn retry_until_external_id_resolves() {
            let fulfillment = OrderFulfillment::new(
                Decimal::new(150_25, 2),
                Decimal::new(1, 0),
                Decimal::new(1_25, 2),
                Currency::Usd,
            );
            let (broker, trade_store, external_order_store) = create_broker_with_client(Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_order_result(Ok(("delayed".into(), Ok(fulfillment.clone())))),
            ))
            .await;
            let mut stream = broker.order_results().await.unwrap();

            let (item, order_id) = tokio::join!(stream.next(), async {
                sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL / 2).await;
                register_external_order(&trade_store, &external_order_store, "delayed").await
            });

            assert_eq!(item.unwrap().unwrap(), (order_id, Ok(fulfillment)));
        }

        #[tokio::test]
        async fn propagate_client_error() {
            let (broker, ..) = create_broker_with_client(Arc::new(
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_order_result(Err(BrokerClientError::new("connection lost"))),
            ))
            .await;

            assert!(matches!(
                broker.order_results().await.unwrap().next().await.unwrap(),
                Err(BrokerError::Client(_)),
            ));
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

        let broker = Broker::new(
            Arc::new(StubBrokerClient::new(
                sample_cash(),
                sample_positions(),
                ticks,
            )),
            Arc::new(TursoContractStore::new(database.clone())),
            price_store.clone(),
            size_store.clone(),
            Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
            Arc::new(TransientJobProcessor::new()),
            Arc::new(ClockTimer::new()),
        );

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
        let client = Arc::new(StubBrokerClient::new(
            sample_cash(),
            sample_positions(),
            vec![],
        ));
        let broker = Broker::new(
            client.clone(),
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoPriceTickStore::new(database.clone())),
            Arc::new(TursoSizeTickStore::new(database.clone())),
            Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
            Arc::new(TransientJobProcessor::new()),
            Arc::new(ClockTimer::new()),
        );

        let ids = [sample_contract().id()].into();

        broker.subscribe_market_data(&ids).await.unwrap();
        broker.subscribe_market_data(&ids).await.unwrap();

        assert_eq!(client.subscription_count(), 1);
    }

    mod is_subscribed {
        use super::*;

        #[tokio::test]
        async fn return_false_initially() {
            let (broker, ..) = create_broker().await;

            assert!(!broker.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn return_true_after_subscription() {
            let (broker, ..) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(broker.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (broker, ..) = create_broker().await;

            broker
                .subscribe_market_data(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(!broker.is_subscribed(ContractId::new(999)).await);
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
        async fn delegate() {
            let (broker, ..) = create_broker().await;
            let portfolio = broker.portfolio().await.unwrap();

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
            let broker = Broker::new(
                Arc::new(StubBrokerClient::new(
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
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
                Arc::new(TransientJobProcessor::new()),
                Arc::new(ClockTimer::new()),
            );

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

            let portfolio = broker.portfolio().await.unwrap();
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
            let broker = Broker::new(
                Arc::new(StubBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                contract_store.clone(),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
                Arc::new(TransientJobProcessor::new()),
                Arc::new(ClockTimer::new()),
            );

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
}
