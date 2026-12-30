//! A broker.

mod error;
mod submission_tracker;

pub use self::error::BrokerError;
use self::submission_tracker::SubmissionTracker;
use crate::{
    AccountId, Client,
    contract_store::ContractStore,
    external_broker_client::ExternalBrokerClient,
    external_order_store::ExternalOrderStore,
    news_store::NewsStore,
    order_result_notifier::OrderResultNotifier,
    telemetry::order_attributes,
    trade_store::{OrderSubmission, TradeStore},
};
use alloc::sync::Arc;
use core::time::Duration;
use futures::{
    StreamExt, TryStreamExt,
    future::try_join_all,
    stream::{self, BoxStream},
};
use jiff::Timestamp;
use opentelemetry::metrics::{Counter, Meter};
use piccat_core::{
    Contract, ContractId, ContractValue, Currency, NewsArticle, Order, OrderAnalysis,
    OrderFulfillment, OrderValue, Portfolio, TradingDay,
};
use tokio::{select, sync::broadcast::error::RecvError, time::timeout, try_join};
use tracing::{error, info, warn};
use uuid::Uuid;

const MAX_CONCURRENT_QUERIES: usize = 8;
const SUBMISSION_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Clone)]
struct Metrics {
    orders: Counter<u64>,
    orders_submitted: Counter<u64>,
    orders_failed: Counter<u64>,
    order_quantity: Counter<f64>,
    order_quantity_submitted: Counter<f64>,
    order_quantity_failed: Counter<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            orders: meter.u64_counter("orders").build(),
            orders_submitted: meter.u64_counter("orders.submitted").build(),
            orders_failed: meter.u64_counter("orders.failed").build(),
            order_quantity: meter.f64_counter("order_quantity").build(),
            order_quantity_submitted: meter.f64_counter("order_quantity.submitted").build(),
            order_quantity_failed: meter.f64_counter("order_quantity.failed").build(),
        }
    }
}

/// A broker.
#[derive(Clone)]
pub struct Broker {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    news_store: Arc<dyn NewsStore + Send + Sync>,
    order_result_notifier: OrderResultNotifier,
    submissions: SubmissionTracker,
    metrics: Metrics,
}

impl Broker {
    /// Creates a broker.
    pub fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        news_store: Arc<dyn NewsStore + Send + Sync>,
        order_result_notifier: OrderResultNotifier,
        meter: &Meter,
    ) -> Self {
        Self {
            client,
            contract_store,
            external_order_store,
            trade_store,
            news_store,
            order_result_notifier,
            submissions: SubmissionTracker::new(),
            metrics: Metrics::new(meter),
        }
    }

    /// Returns `true` if the account is a paper account.
    pub fn is_paper(&self, account: AccountId) -> Result<bool, BrokerError> {
        self.validate_account(account)?;

        Ok(self.client.is_paper(account)?)
    }

    fn validate_account(&self, account: AccountId) -> Result<(), BrokerError> {
        if self.client.has_account(account) {
            Ok(())
        } else {
            Err(BrokerError::AccountNotFound(account))
        }
    }

    /// Returns a contract by ID.
    pub async fn contract(&self, contract_id: ContractId) -> Result<Contract, BrokerError> {
        self.complete_contract(contract_id, self.contract_store.get(contract_id).await?)
            .await
    }

    /// Returns contracts by IDs.
    pub async fn contracts(&self, ids: &[ContractId]) -> Result<Vec<Contract>, BrokerError> {
        self.complete_contracts(self.contract_store.list(ids).await?)
            .await
    }

    /// Finds contracts.
    pub async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<Contract>, BrokerError> {
        self.complete_contracts(
            self.find_stored_contracts(symbol, currency, exchange)
                .await?,
        )
        .await
    }

    async fn find_stored_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<(ContractId, ContractValue)>, BrokerError> {
        if let Some(exchange) = exchange {
            let value = ContractValue::new(symbol.into(), currency, exchange.into());

            if let Some(id) = self.contract_store.find(&value).await? {
                return Ok(vec![(id, value)]);
            }
        }

        try_join_all(
            self.client
                .find_contracts(symbol, currency, exchange)
                .await?
                .into_iter()
                .map(|value| async move {
                    Ok((
                        if let Some(id) = self.contract_store.find(&value).await? {
                            id
                        } else {
                            self.contract_store.create(&value).await?
                        },
                        value,
                    ))
                }),
        )
        .await
    }

    async fn complete_contract(
        &self,
        id: ContractId,
        value: ContractValue,
    ) -> Result<Contract, BrokerError> {
        match self.client.contract_rule(&value).await {
            Ok(rule) => Ok(Contract::new(
                id,
                value.symbol().into(),
                value.currency(),
                value.exchange().into(),
                rule.price_increments().into(),
                rule.lot_size(),
            )),
            Err(error) => {
                warn!(
                    contract_id = %id,
                    symbol = value.symbol(),
                    currency = %value.currency(),
                    %error,
                    "contract rule query failed",
                );

                Err(BrokerError::ContractRule { id, value, error })
            }
        }
    }

    async fn complete_contracts(
        &self,
        contracts: Vec<(ContractId, ContractValue)>,
    ) -> Result<Vec<Contract>, BrokerError> {
        stream::iter(
            contracts
                .into_iter()
                .map(|(id, value)| self.complete_contract(id, value)),
        )
        .buffered(MAX_CONCURRENT_QUERIES)
        .try_collect()
        .await
    }

    /// Returns trading days.
    pub async fn trading_days(
        &self,
        contract_id: ContractId,
    ) -> Result<Vec<TradingDay>, BrokerError> {
        Ok(self
            .client
            .trading_days(&self.contract_store.get(contract_id).await?)
            .await?)
    }

    /// Returns news articles.
    pub async fn news_articles(&self, since: Timestamp) -> Result<Vec<NewsArticle>, BrokerError> {
        Ok(self.news_store.latest(since).await?)
    }

    /// Returns a portfolio.
    pub async fn portfolio(&self, account: AccountId) -> Result<Portfolio, BrokerError> {
        self.validate_account(account)?;

        let (cash, settled_cash, buying_power, positions) = try_join!(
            self.client.cash(account),
            self.client.settled_cash(account),
            self.client.buying_power(account),
            self.client.positions(account),
        )?;

        Ok(Portfolio::new(
            cash,
            stream::iter(
                positions
                    .into_iter()
                    .map(|(contract, position)| async move {
                        Ok::<_, BrokerError>((
                            self.find_stored_contracts(
                                contract.symbol(),
                                contract.currency(),
                                Some(contract.exchange()),
                            )
                            .await?
                            .into_iter()
                            .map(|(id, _)| id)
                            .next()
                            .ok_or(BrokerError::ContractNotAvailable(contract))?,
                            position,
                        ))
                    }),
            )
            .buffer_unordered(MAX_CONCURRENT_QUERIES)
            .try_collect()
            .await?,
            buying_power,
        )
        .with_settled_cash(settled_cash))
    }

    /// Submits an order.
    pub async fn submit_order(
        &self,
        id: Uuid,
        order: OrderValue,
        rationale: &str,
        client: &Client,
    ) -> Result<Order, BrokerError> {
        self.validate_account(client.account())?;

        let contract = self.contract_store.get(order.contract_id()).await?;
        let broker = self.clone();
        let rationale = rationale.to_owned();
        let client_id = client.id();
        let client = client.clone();

        self.submissions
            .spawn(id, async move {
                broker
                    .process_submission(id, &order, &rationale, &client, &contract)
                    .await
                    .inspect_err(|error| {
                        warn!(
                            order_id = %id,
                            %client_id,
                            contract_id = %order.contract_id(),
                            quantity = %order.quantity(),
                            side = %order.side(),
                            type = %order.r#type(),
                            %error,
                            "order submission failed",
                        );
                    })
            })
            .ok_or(BrokerError::ShuttingDown)?
            .await
            .map_err(|error| {
                error!(order_id = %id, %client_id, %error, "order submission aborted");

                BrokerError::Join("order submission aborted".into())
            })?
    }

    /// Stops accepting orders and waits for ongoing order submissions.
    pub async fn wait_for_submissions(&self) {
        if timeout(SUBMISSION_TIMEOUT, self.submissions.close())
            .await
            .is_err()
        {
            error!(
                order_ids = ?self.submissions.unfinished_order_ids(),
                "order submissions unfinished",
            );
        }
    }

    async fn process_submission(
        &self,
        id: Uuid,
        order: &OrderValue,
        rationale: &str,
        client: &Client,
        contract: &ContractValue,
    ) -> Result<Order, BrokerError> {
        let account = client.account();
        let Some(order) = self
            .trade_store
            .create_order(id, order, rationale, client.id(), account)
            .await?
        else {
            return self.submitted_order(id, order, rationale, client).await;
        };
        let attributes = order_attributes(contract, &order, account, client.label());
        let quantity = order.quantity().try_into()?;

        self.metrics.orders.add(1, &attributes);
        self.metrics.order_quantity.add(quantity, &attributes);

        let external_order = match self.client.submit_order(account, &order, contract).await {
            Ok(external_order) => external_order,
            Err(error) => {
                self.trade_store
                    .update_order_result(order.id(), &Err(error.to_string()))
                    .await?;
                self.order_result_notifier.notify(account, order.id());

                self.metrics.orders_failed.add(1, &attributes);
                self.metrics
                    .order_quantity_failed
                    .add(quantity, &attributes);

                return Err(error.into());
            }
        };

        self.external_order_store
            .create(order.id(), &external_order)
            .await?;

        info!(
            contract_id = %order.contract_id(),
            order_id = %order.id(),
            client_id = %client.id(),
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

    async fn submitted_order(
        &self,
        id: Uuid,
        order: &OrderValue,
        rationale: &str,
        client: &Client,
    ) -> Result<Order, BrokerError> {
        let submission = self
            .trade_store
            .order_submission(id)
            .await?
            .ok_or(BrokerError::OrderNotFound(id))?;

        if submission
            != OrderSubmission::new(
                Order::new(
                    id,
                    order.contract_id(),
                    order.side(),
                    order.r#type(),
                    order.quantity(),
                    order.time_in_force(),
                    submission.order().created_at(),
                ),
                rationale.into(),
                client.id(),
                client.account(),
            )
        {
            return Err(BrokerError::OrderAlreadyExists(id));
        }

        if self.external_order_store.get(id).await?.is_none()
            && self
                .trade_store
                .order_result(id, client.account())
                .await?
                .is_none_or(|(_, result)| result.is_none())
        {
            return Err(BrokerError::OrderOutcomeUnknown(id));
        }

        info!(order_id = %id, client_id = %client.id(), "order already submitted");

        Ok(submission.into_order())
    }

    /// Returns an order result.
    pub async fn order_result(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, BrokerError> {
        Ok(self.trade_store.order_result(order_id, account).await?)
    }

    /// Returns order results.
    pub async fn order_results(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, BrokerError> {
        Ok(self.trade_store.order_results(from, to, account).await?)
    }

    /// Streams order results.
    pub async fn stream_order_results(
        &self,
        since: Timestamp,
        account: AccountId,
        shutdown: impl Future<Output = ()> + Clone + Send + 'static,
    ) -> Result<
        BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), BrokerError>>,
        BrokerError,
    > {
        // Subscribe first so that no result stored during the read is missed.
        let receiver = self.order_result_notifier.subscribe();
        let trade_store = self.trade_store.clone();

        Ok(stream::iter(
            self.trade_store
                .order_results(since, Timestamp::MAX, account)
                .await?
                .into_iter()
                .map(Ok),
        )
        .chain(stream::try_unfold(receiver, move |mut receiver| {
            let trade_store = trade_store.clone();
            let shutdown = shutdown.clone();

            async move {
                loop {
                    // Prefer notifications so that a shutdown does not drop pending ones.
                    let result = select! {
                        biased;

                        result = receiver.recv() => result,
                        () = shutdown.clone() => return Ok(None),
                    };

                    match result {
                        Ok((order_account, order_id)) => {
                            if order_account == account
                                && let Some((order, Some(result))) =
                                    trade_store.order_result(order_id, account).await?
                            {
                                return Ok(Some(((order, result), receiver)));
                            }
                        }
                        Err(RecvError::Lagged(_)) => {
                            return Err(BrokerError::OrderResultStreamLagged);
                        }
                        Err(RecvError::Closed) => return Ok(None),
                    }
                }
            }
        }))
        .boxed())
    }

    /// Cancels an order.
    pub async fn cancel_order(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<(), BrokerError> {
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
        account: AccountId,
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoExternalOrderStore, TursoNewsStore, TursoTradeStore,
        external_broker_client::{
            ContractRule, ExternalBrokerClientError, StubExternalBrokerClient,
        },
        store::turso::create_test_database,
        test::{
            LIVE_ACCOUNT, PAPER_ACCOUNT, client_for_account, create_contract_with_rule,
            sample_contract, sample_trading_day,
        },
        trade_store::TradeStore,
    };
    use alloc::collections::BTreeMap;
    use core::pin::pin;
    use futures::poll;
    use opentelemetry::KeyValue;
    use piccat_core::{
        ClockTimer, ContractValue, Currency, Money, OrderSide, OrderType, OrderValue, Position,
        PriceIncrement, TimeInForce,
    };
    use rust_decimal::Decimal;
    use tokio::task::yield_now;
    use turso::Database;

    #[expect(clippy::inconsistent_digit_grouping)]
    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_contract_value() -> ContractValue {
        ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into())
    }

    fn sample_rule_without_lot_size() -> ContractRule {
        ContractRule::new(
            vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 2))],
            None,
        )
    }

    fn sample_positions() -> BTreeMap<ContractValue, Position> {
        [(
            sample_contract_value(),
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    async fn create_database_with_sample_contract() -> Database {
        let database = create_test_database().await;

        TursoContractStore::new(database.clone())
            .create(&sample_contract_value())
            .await
            .unwrap();

        database
    }

    async fn create_broker() -> (Broker, Arc<StubExternalBrokerClient>, Arc<TursoTradeStore>) {
        let database = create_database_with_sample_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let client = Arc::new(StubExternalBrokerClient::new(
            sample_cash(),
            sample_positions(),
            vec![],
        ));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));

        (
            Broker::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                trade_store.clone(),
                Arc::new(TursoNewsStore::new(database.clone(), timer)),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
            ),
            client,
            trade_store,
        )
    }

    async fn drop_request(
        request: impl Future<Output = Result<Order, BrokerError>>,
        condition: impl AsyncFn() -> bool,
    ) {
        let mut request = pin!(request);

        while !condition().await {
            assert!(poll!(&mut request).is_pending());
            yield_now().await;
        }
    }

    mod submit_order {
        use super::*;
        use crate::{
            external_order_store::ExternalOrderStore,
            test::{OTHER_CLIENT_ID, counter_value, meter_provider},
        };
        use futures::future::join_all;
        use opentelemetry::metrics::MeterProvider;
        use tokio::{sync::Semaphore, time::Instant};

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
            create_broker_with_meter(client, &opentelemetry::global::meter("piccat")).await
        }

        async fn create_broker_with_meter(
            client: Arc<StubExternalBrokerClient>,
            meter: &Meter,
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
                external_order_store.clone(),
                trade_store.clone(),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                OrderResultNotifier::new(),
                meter,
            );

            (broker, trade_store, external_order_store)
        }

        #[tokio::test]
        async fn delegate_to_external_broker_client() {
            let (broker, client, ..) = create_broker().await;

            broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "delegating to broker client",
                    &client_for_account(LIVE_ACCOUNT),
                )
                .await
                .unwrap();

            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn persist_created_order() {
            let (broker, _, trade_store) = create_broker().await;

            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "persisting an order",
                    &client_for_account(LIVE_ACCOUNT),
                )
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
            let (broker, _, external_order_store) = create_broker_with_client(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]).into(),
            )
            .await;

            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "persisting an external order",
                    &client_for_account(LIVE_ACCOUNT),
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
        async fn skip_contract_rule() {
            let (broker, client, _) = create_broker().await;

            broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "skipping rule",
                    &client_for_account(LIVE_ACCOUNT),
                )
                .await
                .unwrap();

            assert_eq!(client.contract_rule_query_count(), 0);
        }

        #[tokio::test]
        async fn propagate_submission_failure() {
            let (broker, ..) = create_broker_with_client(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
            )
            .await;

            assert!(matches!(
                broker
                    .submit_order(
                        Uuid::now_v7(),
                        sample_order_value(),
                        "expecting rejection",
                        &client_for_account(LIVE_ACCOUNT)
                    )
                    .await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn record_failure_result_on_submission_failure() {
            let (broker, trade_store, _) = create_broker_with_client(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
            )
            .await;

            broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "expecting rejection",
                    &client_for_account(LIVE_ACCOUNT),
                )
                .await
                .unwrap_err();

            let results = trade_store
                .order_results(
                    Timestamp::now() - Duration::from_hours(24),
                    Timestamp::now() + Duration::from_hours(24),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(results.len(), 1);
            assert!(results[0].1.is_err());
        }

        #[tokio::test]
        async fn return_resubmitted_order() {
            let (broker, client, _) = create_broker().await;
            let id = Uuid::now_v7();

            for _ in 0..2 {
                assert_eq!(
                    broker
                        .submit_order(
                            id,
                            sample_order_value(),
                            "resubmitting",
                            &client_for_account(LIVE_ACCOUNT),
                        )
                        .await
                        .unwrap()
                        .id(),
                    id,
                );
            }

            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn submit_order_once_concurrently() {
            let (broker, client, _) = create_broker().await;
            let id = Uuid::now_v7();
            let submit = async || {
                broker
                    .submit_order(
                        id,
                        sample_order_value(),
                        "resubmitting",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await
            };

            for result in join_all((0..8).map(|_| submit())).await {
                assert!(matches!(
                    result,
                    Ok(_) | Err(BrokerError::OrderOutcomeUnknown(_)),
                ));
            }

            assert_eq!(submit().await.unwrap().id(), id);
            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn return_resubmitted_order_after_failure() {
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected"))),
            );
            let (broker, trade_store, _) = create_broker_with_client(client.clone()).await;
            let id = Uuid::now_v7();
            let submit = async || {
                broker
                    .submit_order(
                        id,
                        sample_order_value(),
                        "resubmitting",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await
            };

            assert!(matches!(submit().await, Err(BrokerError::Client(_))));
            assert_eq!(submit().await.unwrap().id(), id);
            assert_eq!(client.submitted_orders().await.len(), 1);
            assert_eq!(
                trade_store
                    .order_result(id, LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                Some(Err("rejected".into())),
            );
        }

        #[tokio::test]
        async fn reject_resubmitted_order_with_unknown_outcome() {
            let (broker, client, trade_store) = create_broker().await;
            let id = Uuid::now_v7();

            // Simulate a broker stopped before recording the outcome.
            trade_store
                .create_order(
                    id,
                    &sample_order_value(),
                    "resubmitting",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                broker
                    .submit_order(
                        id,
                        sample_order_value(),
                        "resubmitting",
                        &client_for_account(LIVE_ACCOUNT)
                    )
                    .await,
                Err(BrokerError::OrderOutcomeUnknown(id)),
            );
            assert!(client.submitted_orders().await.is_empty());
        }

        #[tokio::test]
        async fn finish_submission_dropped_before_sending() {
            let gate = Arc::new(Semaphore::new(0));
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_submission_gate(gate.clone()),
            );
            let (broker, trade_store, external_order_store) =
                create_broker_with_client(client.clone()).await;
            let id = Uuid::now_v7();
            let submit = async || {
                broker
                    .submit_order(
                        id,
                        sample_order_value(),
                        "dropping",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await
            };

            drop_request(submit(), async || {
                trade_store.order_submission(id).await.unwrap().is_some()
            })
            .await;

            assert!(client.submitted_orders().await.is_empty());
            assert_eq!(submit().await, Err(BrokerError::OrderOutcomeUnknown(id)));

            gate.add_permits(2);

            while external_order_store.get(id).await.unwrap().is_none() {
                yield_now().await;
            }

            assert_eq!(submit().await.unwrap().id(), id);
            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn finish_submission_dropped_after_sending() {
            let gate = Arc::new(Semaphore::new(1));
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_submission_gate(gate.clone()),
            );
            let (broker, _, external_order_store) = create_broker_with_client(client.clone()).await;
            let id = Uuid::now_v7();
            let submit = async || {
                broker
                    .submit_order(
                        id,
                        sample_order_value(),
                        "dropping",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await
            };

            drop_request(submit(), async || {
                !client.submitted_orders().await.is_empty()
            })
            .await;

            assert_eq!(external_order_store.get(id).await.unwrap(), None);
            assert_eq!(submit().await, Err(BrokerError::OrderOutcomeUnknown(id)));

            gate.add_permits(1);

            while external_order_store.get(id).await.unwrap().is_none() {
                yield_now().await;
            }

            assert_eq!(submit().await.unwrap().id(), id);
            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn wait_for_submission_on_shutdown() {
            let gate = Arc::new(Semaphore::new(1));
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_submission_gate(gate.clone()),
            );
            let (broker, _, external_order_store) = create_broker_with_client(client.clone()).await;
            let id = Uuid::now_v7();

            drop_request(
                broker.submit_order(
                    id,
                    sample_order_value(),
                    "shutting down",
                    &client_for_account(LIVE_ACCOUNT),
                ),
                async || !client.submitted_orders().await.is_empty(),
            )
            .await;

            let mut completion = pin!(broker.wait_for_submissions());

            assert!(poll!(&mut completion).is_pending());

            gate.add_permits(1);
            completion.await;

            assert!(external_order_store.get(id).await.unwrap().is_some());
        }

        #[tokio::test]
        async fn report_aborted_submission() {
            let gate = Arc::new(Semaphore::new(0));
            let (broker, ..) = create_broker_with_client(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_submission_gate(gate.clone())
                    .into(),
            )
            .await;

            // The stub panics on a closed gate.
            gate.close();

            assert!(matches!(
                broker
                    .submit_order(
                        Uuid::now_v7(),
                        sample_order_value(),
                        "panicking",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await,
                Err(BrokerError::Join(message)) if message == "order submission aborted",
            ));
        }

        #[tokio::test(start_paused = true)]
        async fn time_out_waiting_for_submission() {
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_submission_gate(Semaphore::new(1).into()),
            );
            let (broker, ..) = create_broker_with_client(client.clone()).await;
            let id = Uuid::now_v7();

            drop_request(
                broker.submit_order(
                    id,
                    sample_order_value(),
                    "shutting down",
                    &client_for_account(LIVE_ACCOUNT),
                ),
                async || !client.submitted_orders().await.is_empty(),
            )
            .await;

            let start = Instant::now();

            broker.wait_for_submissions().await;

            assert_eq!(start.elapsed(), SUBMISSION_TIMEOUT);
            assert_eq!(broker.submissions.unfinished_order_ids(), [id].into());
        }

        #[tokio::test]
        async fn reject_order_on_shutdown() {
            let (broker, client, _) = create_broker().await;

            broker.wait_for_submissions().await;

            assert_eq!(
                broker
                    .submit_order(
                        Uuid::now_v7(),
                        sample_order_value(),
                        "shutting down",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await,
                Err(BrokerError::ShuttingDown),
            );
            assert!(client.submitted_orders().await.is_empty());
        }

        #[tokio::test]
        async fn reject_used_order_id() {
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_account(LIVE_ACCOUNT)
                    .with_paper_account(PAPER_ACCOUNT),
            );
            let (broker, ..) = create_broker_with_client(client.clone()).await;
            let id = Uuid::now_v7();

            broker
                .submit_order(
                    id,
                    sample_order_value(),
                    "submitting first",
                    &client_for_account(LIVE_ACCOUNT),
                )
                .await
                .unwrap();

            for (order, rationale, client) in [
                (
                    OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Sell,
                        OrderType::Market,
                        Decimal::new(5, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "submitting first",
                    client_for_account(LIVE_ACCOUNT),
                ),
                (
                    sample_order_value(),
                    "submitting second",
                    client_for_account(LIVE_ACCOUNT),
                ),
                (
                    sample_order_value(),
                    "submitting first",
                    client_for_account(PAPER_ACCOUNT),
                ),
                (
                    sample_order_value(),
                    "submitting first",
                    Client::new(OTHER_CLIENT_ID.parse().unwrap(), "bar".into(), LIVE_ACCOUNT),
                ),
            ] {
                assert_eq!(
                    broker.submit_order(id, order, rationale, &client).await,
                    Err(BrokerError::OrderAlreadyExists(id)),
                );
            }

            assert_eq!(client.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn count_resubmitted_order_once_with_client_label() {
            let (provider, exporter) = meter_provider();
            let (broker, ..) = create_broker_with_meter(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]).into(),
                &provider.meter("test"),
            )
            .await;
            let id = Uuid::now_v7();

            for _ in 0..2 {
                broker
                    .submit_order(
                        id,
                        sample_order_value(),
                        "resubmitting",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await
                    .unwrap();
            }

            provider.force_flush().unwrap();

            for name in ["orders", "orders.submitted"] {
                assert_eq!(
                    counter_value(&exporter, name, &[KeyValue::new("client", "foo")]),
                    Some(1),
                );
            }
        }
    }

    mod analyze_order {
        use super::*;
        use piccat_core::OrderAnalysis;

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
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
            );

            assert_eq!(
                broker
                    .analyze_order(&sample_order_value(), LIVE_ACCOUNT)
                    .await
                    .unwrap(),
                OrderAnalysis::new(Decimal::new(125, 2), Currency::Usd),
            );
        }

        #[tokio::test]
        async fn skip_contract_rule() {
            let (broker, client, _) = create_broker().await;

            broker
                .analyze_order(&sample_order_value(), LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(client.contract_rule_query_count(), 0);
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
            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
            );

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

            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                trade_store.clone(),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
            );

            (broker, trade_store)
        }

        #[tokio::test]
        async fn delegate_to_external_broker_client() {
            let (broker, client, ..) = create_broker().await;
            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "preparing for cancellation",
                    &client_for_account(LIVE_ACCOUNT),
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
            let (broker, _, trade_store) = create_broker().await;
            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "preparing for cancellation",
                    &client_for_account(LIVE_ACCOUNT),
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
                    Uuid::now_v7(),
                    sample_order_value(),
                    "preparing for cancellation",
                    &client_for_account(LIVE_ACCOUNT),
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
            let (broker, client, trade_store) = create_broker().await;
            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "preparing for cancellation",
                    &client_for_account(LIVE_ACCOUNT),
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
            let (broker, _) = create_broker_with_client(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_cancellation(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
            )
            .await;
            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "preparing for cancellation",
                    &client_for_account(LIVE_ACCOUNT),
                )
                .await
                .unwrap();

            assert!(matches!(
                broker.cancel_order(order.id(), LIVE_ACCOUNT).await,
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

            Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
            )
        }

        #[tokio::test]
        async fn route_paper_order_to_paper_account() {
            let client = Arc::new(multi_account_client());
            let broker = create_broker_with_client(client.clone()).await;

            broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "paper order",
                    &client_for_account(PAPER_ACCOUNT),
                )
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
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "live order",
                    &client_for_account(LIVE_ACCOUNT),
                )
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
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "paper order",
                    &client_for_account(PAPER_ACCOUNT),
                )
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
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "live order",
                    &client_for_account(LIVE_ACCOUNT),
                )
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
            let account = AccountId::new(99);

            assert_eq!(
                broker
                    .submit_order(
                        Uuid::now_v7(),
                        sample_order_value(),
                        "unknown account",
                        &client_for_account(account)
                    )
                    .await
                    .unwrap_err(),
                BrokerError::AccountNotFound(account),
            );
            assert!(client.submitted_orders().await.is_empty());
        }

        #[tokio::test]
        async fn reject_is_paper_for_unknown_account() {
            let broker = create_broker_with_client(multi_account_client().into()).await;
            let account = AccountId::new(99);

            assert_eq!(
                broker.is_paper(account),
                Err(BrokerError::AccountNotFound(account)),
            );
        }

        #[tokio::test]
        async fn tag_order_metrics_with_account() {
            let broker = create_broker_with_client(multi_account_client().into()).await;
            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "paper order",
                    &client_for_account(PAPER_ACCOUNT),
                )
                .await
                .unwrap();

            assert!(
                order_attributes(&sample_contract_value(), &order, PAPER_ACCOUNT, "foo")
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
            let (broker, _, trade_store) = create_broker().await;
            let order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &sample_order_value(),
                    "querying",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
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
            let (broker, _, trade_store) = create_broker().await;
            let order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &sample_order_value(),
                    "querying",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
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
            let (broker, _, trade_store) = create_broker().await;
            let order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &sample_order_value(),
                    "querying",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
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
                    Timestamp::now() - Duration::from_hours(24),
                    Timestamp::now() + Duration::from_hours(24),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(results.len(), 1);
            assert_eq!(results[0].0.id(), order.id());
        }
    }

    mod stream_order_results {
        use super::*;
        use crate::{
            ClientId, OrderResultProcessor, OrderResultProcessorError,
            external_broker_client::OrderResultEntry,
            order_result_notifier,
            test::{sample_client_list, sample_fulfillment, sample_order_value, sample_time},
        };
        use async_trait::async_trait;
        use core::future::{pending, ready};
        use futures::{FutureExt, future::BoxFuture};
        use piccat_core::{StoreError, StubTimer};
        use tokio::sync::{Mutex, Semaphore};

        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        type OrderResultStream =
            BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), BrokerError>>;

        struct HookedTradeStore {
            store: Arc<TursoTradeStore>,
            after_read: Mutex<Option<BoxFuture<'static, Result<(), StoreError>>>>,
        }

        impl HookedTradeStore {
            async fn run_hook(&self) -> Result<(), StoreError> {
                if let Some(hook) = self.after_read.lock().await.take() {
                    hook.await?;
                }

                Ok(())
            }
        }

        #[async_trait]
        impl TradeStore for HookedTradeStore {
            async fn update_order_result(
                &self,
                order_id: Uuid,
                result: &Result<OrderFulfillment, String>,
            ) -> Result<bool, StoreError> {
                self.store.update_order_result(order_id, result).await
            }

            async fn orders(
                &self,
                from: Timestamp,
                to: Timestamp,
                account: AccountId,
            ) -> Result<Vec<Order>, StoreError> {
                self.store.orders(from, to, account).await
            }

            async fn order_results(
                &self,
                from: Timestamp,
                to: Timestamp,
                account: AccountId,
            ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
                let results = self.store.order_results(from, to, account).await?;

                self.run_hook().await?;

                Ok(results)
            }

            async fn order_result(
                &self,
                order_id: Uuid,
                account: AccountId,
            ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError>
            {
                let result = self.store.order_result(order_id, account).await?;

                self.run_hook().await?;

                Ok(result)
            }

            async fn order_submission(
                &self,
                order_id: Uuid,
            ) -> Result<Option<OrderSubmission>, StoreError> {
                self.store.order_submission(order_id).await
            }

            async fn create_order(
                &self,
                id: Uuid,
                order: &OrderValue,
                rationale: &str,
                client: ClientId,
                account: AccountId,
            ) -> Result<Option<Order>, StoreError> {
                self.store
                    .create_order(id, order, rationale, client, account)
                    .await
            }
        }

        fn create_broker_with_trade_store(
            database: &Database,
            client: Arc<StubExternalBrokerClient>,
            trade_store: Arc<dyn TradeStore + Send + Sync>,
        ) -> (Broker, OrderResultNotifier) {
            let timer = Arc::new(ClockTimer::new());
            let notifier = OrderResultNotifier::new();

            (
                Broker::new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(
                        database.clone(),
                        timer.clone(),
                    )),
                    trade_store,
                    Arc::new(TursoNewsStore::new(database.clone(), timer)),
                    notifier.clone(),
                    &opentelemetry::global::meter("piccat"),
                ),
                notifier,
            )
        }

        async fn create_broker_with_times(
            times: Vec<Timestamp>,
        ) -> (Broker, Arc<TursoTradeStore>, OrderResultNotifier) {
            let database = create_database_with_sample_contract().await;
            let trade_store = Arc::new(TursoTradeStore::new(
                database.clone(),
                Arc::new(StubTimer::new(times)),
            ));
            let (broker, notifier) = create_broker_with_trade_store(
                &database,
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]).into(),
                trade_store.clone(),
            );

            (broker, trade_store, notifier)
        }

        async fn create_order(trade_store: &TursoTradeStore, account: AccountId) -> Order {
            trade_store
                .create_order(
                    Uuid::now_v7(),
                    &sample_order_value(),
                    "streaming",
                    client_for_account(account).id(),
                    account,
                )
                .await
                .unwrap()
                .unwrap()
        }

        async fn store_result(
            trade_store: &TursoTradeStore,
            notifier: &OrderResultNotifier,
            account: AccountId,
            order_id: Uuid,
            result: Result<OrderFulfillment, String>,
        ) {
            trade_store
                .update_order_result(order_id, &result)
                .await
                .unwrap();
            notifier.notify(account, order_id);
        }

        async fn stream_order_results(broker: &Broker, since: Timestamp) -> OrderResultStream {
            broker
                .stream_order_results(since, LIVE_ACCOUNT, pending())
                .await
                .unwrap()
        }

        async fn next(
            stream: &mut OrderResultStream,
        ) -> Option<Result<(Uuid, Result<OrderFulfillment, String>), BrokerError>> {
            timeout(TEST_TIMEOUT, stream.next())
                .await
                .unwrap()
                .map(|result| result.map(|(order, result)| (order.id(), result)))
        }

        #[tokio::test]
        async fn yield_stored_results_from_oldest() {
            let time = sample_time();
            let (broker, trade_store, _) = create_broker_with_times(vec![
                time,
                time,
                time + Duration::from_secs(2),
                time + Duration::from_secs(1),
            ])
            .await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, LIVE_ACCOUNT).await;

            trade_store
                .update_order_result(order.id(), &Err("rejected".into()))
                .await
                .unwrap();
            trade_store
                .update_order_result(other.id(), &Ok(sample_fulfillment()))
                .await
                .unwrap();

            let mut stream = stream_order_results(&broker, time + Duration::from_secs(1)).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((other.id(), Ok(sample_fulfillment())))),
            );
            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Err("rejected".into())))),
            );
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn yield_result_of_failed_submission() {
            let database = create_database_with_sample_contract().await;
            let (broker, _) = create_broker_with_trade_store(
                &database,
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
                Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
            );
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "expecting rejection",
                    &client_for_account(LIVE_ACCOUNT),
                )
                .await
                .unwrap_err();

            assert_eq!(
                next(&mut stream).await.unwrap().unwrap().1,
                Err("rejected".into()),
            );
        }

        #[tokio::test]
        async fn yield_failure_of_dropped_submission_once() {
            let database = create_database_with_sample_contract().await;
            let gate = Arc::new(Semaphore::new(0));
            let trade_store = Arc::new(TursoTradeStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            ));
            let (broker, _) = create_broker_with_trade_store(
                &database,
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_submission_gate(gate.clone())
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
                trade_store.clone(),
            );
            let id = Uuid::now_v7();
            let submit = async || {
                broker
                    .submit_order(
                        id,
                        sample_order_value(),
                        "dropping",
                        &client_for_account(LIVE_ACCOUNT),
                    )
                    .await
            };
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            drop_request(submit(), async || {
                trade_store.order_submission(id).await.unwrap().is_some()
            })
            .await;

            gate.add_permits(2);

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((id, Err("rejected".into())))),
            );
            assert_eq!(submit().await.unwrap().id(), id);
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn yield_result_from_processor() {
            let database = create_database_with_sample_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let client = Arc::new(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .close_streams_after_items()
                    .enqueue_order_result(Ok(OrderResultEntry {
                        account: LIVE_ACCOUNT,
                        external_id: "stub-1".into(),
                        result: Ok(sample_fulfillment()),
                    })),
            );
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
            let (broker, notifier) =
                create_broker_with_trade_store(&database, client.clone(), trade_store.clone());
            let order = broker
                .submit_order(
                    Uuid::now_v7(),
                    sample_order_value(),
                    "streaming",
                    &client_for_account(LIVE_ACCOUNT),
                )
                .await
                .unwrap();
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            assert_eq!(
                OrderResultProcessor::new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(database, timer)),
                    trade_store,
                    sample_client_list().into(),
                    notifier,
                    &opentelemetry::global::meter("piccat"),
                )
                .run()
                .await,
                Err(OrderResultProcessorError::StreamEnded),
            );
            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn yield_replaced_result() {
            let (broker, trade_store, notifier) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            for message in ["transient outage", "insufficient funds"] {
                store_result(
                    &trade_store,
                    &notifier,
                    LIVE_ACCOUNT,
                    order.id(),
                    Err(message.into()),
                )
                .await;

                assert_eq!(
                    next(&mut stream).await,
                    Some(Ok((order.id(), Err(message.into())))),
                );
            }
        }

        #[tokio::test]
        async fn yield_result_stored_before_first_poll() {
            let (broker, trade_store, notifier) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            store_result(
                &trade_store,
                &notifier,
                LIVE_ACCOUNT,
                order.id(),
                Ok(sample_fulfillment()),
            )
            .await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn yield_result_stored_during_read() {
            let database = create_database_with_sample_contract().await;
            let store = Arc::new(TursoTradeStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            ));
            let order_id = create_order(&store, LIVE_ACCOUNT).await.id();
            let trade_store = Arc::new(HookedTradeStore {
                store: store.clone(),
                after_read: Default::default(),
            });
            let (broker, notifier) = create_broker_with_trade_store(
                &database,
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]).into(),
                trade_store.clone(),
            );

            *trade_store.after_read.lock().await = Some(
                async move {
                    store_result(
                        &store,
                        &notifier,
                        LIVE_ACCOUNT,
                        order_id,
                        Ok(sample_fulfillment()),
                    )
                    .await;

                    Ok(())
                }
                .boxed(),
            );

            assert_eq!(
                next(&mut stream_order_results(&broker, Timestamp::MAX).await).await,
                Some(Ok((order_id, Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn skip_results_stored_before_since() {
            let time = sample_time();
            let (broker, trade_store, _) =
                create_broker_with_times(vec![time, time, time, time + Duration::from_secs(2)])
                    .await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, LIVE_ACCOUNT).await;

            for order in [&order, &other] {
                trade_store
                    .update_order_result(order.id(), &Err("rejected".into()))
                    .await
                    .unwrap();
            }

            let mut stream = stream_order_results(&broker, time + Duration::from_secs(1)).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((other.id(), Err("rejected".into())))),
            );
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn skip_results_of_other_account() {
            let (broker, trade_store, notifier) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, PAPER_ACCOUNT).await;

            store_result(
                &trade_store,
                &notifier,
                PAPER_ACCOUNT,
                other.id(),
                Err("transient outage".into()),
            )
            .await;

            let mut stream = stream_order_results(&broker, Timestamp::UNIX_EPOCH).await;

            store_result(
                &trade_store,
                &notifier,
                PAPER_ACCOUNT,
                other.id(),
                Err("insufficient funds".into()),
            )
            .await;
            store_result(
                &trade_store,
                &notifier,
                LIVE_ACCOUNT,
                order.id(),
                Ok(sample_fulfillment()),
            )
            .await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Ok(sample_fulfillment())))),
            );
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn skip_notification_without_result() {
            let (broker, trade_store, notifier) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            for order_id in [order.id(), Uuid::now_v7()] {
                notifier.notify(LIVE_ACCOUNT, order_id);
            }

            store_result(
                &trade_store,
                &notifier,
                LIVE_ACCOUNT,
                other.id(),
                Ok(sample_fulfillment()),
            )
            .await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((other.id(), Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn release_store_on_drop() {
            let (broker, trade_store, _) = create_broker_with_times(vec![]).await;
            let count = Arc::strong_count(&trade_store);
            let stream = stream_order_results(&broker, Timestamp::MAX).await;

            assert!(Arc::strong_count(&trade_store) > count);

            drop(stream);

            assert_eq!(Arc::strong_count(&trade_store), count);
        }

        #[tokio::test]
        async fn yield_results_stored_before_shutdown() {
            let (broker, trade_store, notifier) = create_broker_with_times(vec![]).await;
            let orders = [
                create_order(&trade_store, LIVE_ACCOUNT).await,
                create_order(&trade_store, LIVE_ACCOUNT).await,
            ];
            let mut stream = broker
                .stream_order_results(Timestamp::MAX, LIVE_ACCOUNT, ready(()))
                .await
                .unwrap();

            for order in &orders {
                store_result(
                    &trade_store,
                    &notifier,
                    LIVE_ACCOUNT,
                    order.id(),
                    Ok(sample_fulfillment()),
                )
                .await;
            }

            for order in &orders {
                assert_eq!(
                    next(&mut stream).await,
                    Some(Ok((order.id(), Ok(sample_fulfillment())))),
                );
            }

            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_on_notifier_drop() {
            let (broker, _, notifier) = create_broker_with_times(vec![]).await;
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            assert!(poll!(stream.next()).is_pending());

            drop((broker, notifier));

            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn fail_on_store_failure() {
            let database = create_database_with_sample_contract().await;
            let (broker, _) = create_broker_with_trade_store(
                &database,
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]).into(),
                Arc::new(HookedTradeStore {
                    store: TursoTradeStore::new(database.clone(), Arc::new(ClockTimer::new()))
                        .into(),
                    after_read: Some(ready(Err(StoreError::new("connection lost"))).boxed()).into(),
                }),
            );

            assert_eq!(
                broker
                    .stream_order_results(Timestamp::UNIX_EPOCH, LIVE_ACCOUNT, pending())
                    .await
                    .err(),
                Some(BrokerError::Store("connection lost".into())),
            );
        }

        #[tokio::test]
        async fn end_with_error_on_store_failure() {
            let database = create_database_with_sample_contract().await;
            let trade_store = Arc::new(HookedTradeStore {
                store: TursoTradeStore::new(database.clone(), Arc::new(ClockTimer::new())).into(),
                after_read: Default::default(),
            });
            let (broker, notifier) = create_broker_with_trade_store(
                &database,
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]).into(),
                trade_store.clone(),
            );
            let mut stream = stream_order_results(&broker, Timestamp::UNIX_EPOCH).await;

            *trade_store.after_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());
            notifier.notify(LIVE_ACCOUNT, Uuid::now_v7());

            assert_eq!(
                next(&mut stream).await,
                Some(Err(BrokerError::Store("connection lost".into()))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_error_on_lag() {
            let (broker, _, notifier) = create_broker_with_times(vec![]).await;
            let mut stream = stream_order_results(&broker, Timestamp::MAX).await;

            for _ in 0..=order_result_notifier::CAPACITY {
                notifier.notify(PAPER_ACCOUNT, Uuid::now_v7());
            }

            assert_eq!(
                next(&mut stream).await,
                Some(Err(BrokerError::OrderResultStreamLagged)),
            );
            assert_eq!(next(&mut stream).await, None);
        }
    }

    mod contract {
        use super::*;

        #[tokio::test]
        async fn get_by_id() {
            let (broker, client, _) = create_broker().await;

            assert_eq!(
                broker.contract(sample_contract().id()).await.unwrap(),
                sample_contract(),
            );
            assert_eq!(client.contract_rule_query_count(), 1);
        }

        #[tokio::test]
        async fn complete_contract() {
            let (broker, ..) = crate::test::create_broker(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_contract_rule("AAPL", Ok(sample_rule_without_lot_size()))
                    .into(),
            )
            .await;

            assert_eq!(
                broker.contract(sample_contract().id()).await.unwrap(),
                create_contract_with_rule(&sample_rule_without_lot_size()),
            );
        }

        #[tokio::test]
        async fn fail_for_unknown_id() {
            let (broker, ..) = create_broker().await;

            assert!(broker.contract(ContractId::new(999)).await.is_err());
        }

        #[tokio::test]
        async fn propagate_rule_query_failure() {
            let error = ExternalBrokerClientError::new("foo");
            let (broker, ..) = crate::test::create_broker(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_contract_rule("AAPL", Err(error.clone()))
                    .into(),
            )
            .await;

            assert_eq!(
                broker.contract(sample_contract().id()).await,
                Err(BrokerError::ContractRule {
                    id: sample_contract().id(),
                    value: sample_contract_value(),
                    error,
                }),
            );
        }
    }

    mod contracts {
        use super::*;

        #[tokio::test]
        async fn list_by_ids() {
            let (broker, ..) = create_broker().await;

            assert_eq!(
                broker.contracts(&[sample_contract().id()]).await.unwrap(),
                vec![sample_contract()],
            );
        }

        #[tokio::test]
        async fn complete_contracts_beyond_query_concurrency() {
            let lot_sizes = (0..2 * MAX_CONCURRENT_QUERIES as i64)
                .map(|index| (format!("SYM{index}"), Decimal::new(100 * (index + 1), 0)))
                .collect::<BTreeMap<_, _>>();
            let (broker, ..) = crate::test::create_broker(
                lot_sizes
                    .iter()
                    .fold(
                        StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]),
                        |client, (symbol, &lot_size)| {
                            client.with_contract_rule(
                                symbol,
                                Ok(ContractRule::new(vec![], Some(lot_size))),
                            )
                        },
                    )
                    .into(),
            )
            .await;
            let ids = stream::iter(lot_sizes.keys())
                .then(async |symbol| {
                    broker
                        .find_contracts(symbol, Currency::Usd, Some("SMART"))
                        .await
                        .unwrap()[0]
                        .id()
                })
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                broker
                    .contracts(&ids)
                    .await
                    .unwrap()
                    .iter()
                    .map(|contract| (contract.symbol().into(), contract.lot_size().unwrap()))
                    .collect::<BTreeMap<_, _>>(),
                lot_sizes,
            );
        }

        #[tokio::test]
        async fn propagate_any_rule_query_failure() {
            let error = ExternalBrokerClientError::new("foo");
            let (broker, ..) = crate::test::create_broker(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_contract_rule("AAPL", Err(error.clone()))
                    .into(),
            )
            .await;
            let id = broker
                .find_contracts("MSFT", Currency::Usd, None)
                .await
                .unwrap()[0]
                .id();

            assert_eq!(
                broker.contracts(&[sample_contract().id(), id]).await,
                Err(BrokerError::ContractRule {
                    id: sample_contract().id(),
                    value: sample_contract_value(),
                    error,
                }),
            );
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
            assert!(portfolio.settled_cash().is_none());
        }

        #[tokio::test]
        async fn skip_contract_rule() {
            let (broker, client, _) = create_broker().await;

            broker.portfolio(LIVE_ACCOUNT).await.unwrap();

            assert_eq!(client.contract_rule_query_count(), 0);
        }

        #[tokio::test]
        async fn return_settled_cash_and_buying_power() {
            let (broker, ..) = crate::test::create_broker(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_settled_cash(Money::new(Decimal::new(80_000, 0), Currency::Usd))
                    .with_buying_power(Money::new(Decimal::new(320_000, 0), Currency::Usd))
                    .into(),
            )
            .await;
            let portfolio = broker.portfolio(LIVE_ACCOUNT).await.unwrap();

            assert_eq!(
                portfolio.settled_cash(),
                Some(Money::new(Decimal::new(80_000, 0), Currency::Usd)),
            );
            assert_eq!(
                portfolio.buying_power(),
                Money::new(Decimal::new(320_000, 0), Currency::Usd),
            );
        }

        #[tokio::test]
        async fn resolve_positions_beyond_query_concurrency() {
            let database = create_test_database().await;
            let broker = Broker::new(
                Arc::new(StubExternalBrokerClient::new(
                    sample_cash(),
                    (0..2 * MAX_CONCURRENT_QUERIES as i64)
                        .map(|index| {
                            (
                                ContractValue::new(
                                    format!("SYM{index}"),
                                    Currency::Usd,
                                    "SMART".into(),
                                ),
                                Position::new(Decimal::new(index + 1, 0), Decimal::new(100, 0)),
                            )
                        })
                        .collect(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoNewsStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
            );

            let portfolio = broker.portfolio(LIVE_ACCOUNT).await.unwrap();

            assert_eq!(portfolio.positions().len(), 2 * MAX_CONCURRENT_QUERIES);
            assert_eq!(
                portfolio
                    .positions()
                    .values()
                    .map(Position::quantity)
                    .sum::<Decimal>(),
                (1..=2 * MAX_CONCURRENT_QUERIES as i64).sum::<i64>().into(),
            );
        }

        #[tokio::test]
        async fn register_unknown_contract() {
            let database = create_test_database().await;
            let contract_store = Arc::new(TursoContractStore::new(database.clone()));
            let broker = Broker::new(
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
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoNewsStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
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

            let portfolio = broker.portfolio(LIVE_ACCOUNT).await.unwrap();
            let contract_id = contract_store
                .find(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                portfolio.position(contract_id).unwrap().quantity(),
                Decimal::new(7, 0),
            );
            assert_eq!(
                portfolio.position(contract_id).unwrap().average_cost(),
                Decimal::new(30_000, 2),
            );
        }
    }

    mod find_contracts {
        use super::*;

        #[tokio::test]
        async fn return_existing() {
            let (broker, ..) = create_broker().await;

            assert_eq!(
                broker
                    .find_contracts("AAPL", Currency::Usd, Some("SMART"))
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
                Arc::new(StubExternalBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                contract_store.clone(),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                Arc::new(TursoNewsStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                OrderResultNotifier::new(),
                &opentelemetry::global::meter("piccat"),
            );

            let contracts = broker
                .find_contracts("MSFT", Currency::Usd, Some("SMART"))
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
                    .unwrap(),
                Some(contracts[0].id()),
            );
        }

        #[tokio::test]
        async fn complete_registered_contract() {
            let (broker, ..) = crate::test::create_broker(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_contract_rule("MSFT", Ok(sample_rule_without_lot_size()))
                    .into(),
            )
            .await;
            let contracts = broker
                .find_contracts("MSFT", Currency::Usd, None)
                .await
                .unwrap();

            assert_eq!(contracts.len(), 1);
            assert_eq!(contracts[0].symbol(), "MSFT");
            assert_eq!(
                contracts[0].price_increments(),
                sample_rule_without_lot_size().price_increments(),
            );
            assert_eq!(contracts[0].lot_size(), None);
        }

        #[tokio::test]
        async fn propagate_rule_query_failure() {
            let error = ExternalBrokerClientError::new("foo");
            let (broker, ..) = crate::test::create_broker(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_contract_rule("AAPL", Err(error.clone()))
                    .into(),
            )
            .await;

            assert_eq!(
                broker
                    .find_contracts("AAPL", Currency::Usd, Some("SMART"))
                    .await,
                Err(BrokerError::ContractRule {
                    id: sample_contract().id(),
                    value: sample_contract_value(),
                    error,
                }),
            );
        }
    }

    mod trading_days {
        use super::*;

        #[tokio::test]
        async fn delegate() {
            let (broker, ..) = crate::test::create_broker(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .with_trading_days(vec![sample_trading_day()])
                    .into(),
            )
            .await;

            assert_eq!(
                broker.trading_days(sample_contract().id()).await.unwrap(),
                [sample_trading_day()],
            );
        }

        #[tokio::test]
        async fn skip_contract_rule() {
            let (broker, client, _) = create_broker().await;

            broker.trading_days(sample_contract().id()).await.unwrap();

            assert_eq!(client.contract_rule_query_count(), 0);
        }

        #[tokio::test]
        async fn fail_for_unknown_id() {
            let (broker, ..) = create_broker().await;

            assert!(broker.trading_days(ContractId::new(999)).await.is_err());
        }
    }
}
