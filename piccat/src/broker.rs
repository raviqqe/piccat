//! A broker.

mod error;

pub use self::error::BrokerError;
use crate::{
    AccountId, contract_store::ContractStore, external_broker_client::ExternalBrokerClient,
    external_order_store::ExternalOrderStore, news_store::NewsStore, order_ledger::OrderLedger,
    telemetry::order_attributes, trade_store::TradeStore,
};
use alloc::sync::Arc;
use futures::{
    StreamExt, TryStreamExt,
    future::try_join_all,
    stream::{self, BoxStream},
};
use jiff::Timestamp;
use opentelemetry::metrics::{Counter, Meter};
use piccat_core::{
    Contract, ContractId, ContractValue, Currency, NewsArticle, Order, OrderAnalysis, OrderEvent,
    OrderEventValue, OrderFulfillment, OrderOutcome, OrderStatus, OrderValue, Portfolio,
    TradingDay,
};
use tokio::try_join;
use tracing::{info, warn};
use uuid::Uuid;

const MAX_CONCURRENT_QUERIES: usize = 8;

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
pub struct Broker {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    news_store: Arc<dyn NewsStore + Send + Sync>,
    order_ledger: Arc<OrderLedger>,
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
        order_ledger: Arc<OrderLedger>,
        meter: &Meter,
    ) -> Self {
        Self {
            client,
            contract_store,
            external_order_store,
            trade_store,
            news_store,
            order_ledger,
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
        order: &OrderValue,
        rationale: &str,
        account: AccountId,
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
                self.order_ledger
                    .append(
                        order.id(),
                        account,
                        OrderEventValue::Rejection {
                            reason: error.to_string(),
                        },
                    )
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
        self.order_ledger
            .append(order.id(), account, OrderEventValue::Acceptance)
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

    /// Returns an order outcome.
    pub async fn order_outcome(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, BrokerError> {
        Ok(self
            .trade_store
            .order_ledger(order_id, account)
            .await?
            .map(|(order, events)| {
                let outcome = convert_outcome(&order, &events);

                (order, outcome)
            }))
    }

    /// Returns order outcomes.
    pub async fn order_outcomes(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, BrokerError> {
        Ok(self
            .trade_store
            .order_ledgers(from, to, account)
            .await?
            .into_iter()
            .filter_map(|(order, events)| {
                convert_outcome(&order, &events).map(|outcome| (order, outcome))
            })
            .collect())
    }

    /// Streams order outcomes.
    pub async fn stream_order_outcomes(
        &self,
        since: Timestamp,
        account: AccountId,
    ) -> Result<
        BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), BrokerError>>,
        BrokerError,
    > {
        // Open the event stream first so that no event stored during the read is missed.
        let events = self.order_ledger.stream(None, account);
        let trade_store = self.trade_store.clone();

        Ok(stream::iter(
            self.order_outcomes(since, Timestamp::MAX, account)
                .await?
                .into_iter()
                .map(Ok),
        )
        .chain(stream::try_unfold(events, move |mut events| {
            let trade_store = trade_store.clone();

            async move {
                while let Some(event) = events.try_next().await? {
                    if let Some((order, order_events)) =
                        trade_store.order_ledger(event.order_id(), account).await?
                        && let Some(outcome) = convert_outcome(&order, &order_events)
                    {
                        return Ok(Some(((order, outcome), events)));
                    }
                }

                Ok(None)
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
        let (order, events) = self
            .trade_store
            .order_ledger(order_id, account)
            .await?
            .ok_or(BrokerError::OrderNotFound(order_id))?;

        if OrderOutcome::from_events(&order, &events)
            .status()
            .is_final()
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

// TODO Return order statuses from the API.
fn convert_outcome(
    order: &Order,
    events: &[OrderEvent],
) -> Option<Result<OrderFulfillment, String>> {
    let outcome = OrderOutcome::from_events(order, events);

    match outcome.status() {
        OrderStatus::Filled => outcome.fulfillment().map(|fulfillment| {
            Ok(OrderFulfillment::new(
                fulfillment.price(),
                fulfillment.quantity(),
                fulfillment.commission(),
                fulfillment.commission_currency(),
            ))
        }),
        OrderStatus::Cancelled | OrderStatus::Rejected => {
            Some(Err(outcome.reason().unwrap_or_default().into()))
        }
        OrderStatus::Pending | OrderStatus::Accepted | OrderStatus::PartiallyFilled => None,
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
            LIVE_ACCOUNT, PAPER_ACCOUNT, create_contract_with_rule, fill_order, sample_contract,
            sample_fulfillment, sample_trading_day,
        },
        trade_store::TradeStore,
    };
    use alloc::collections::BTreeMap;
    use core::time::Duration;
    use opentelemetry::KeyValue;
    use piccat_core::{
        ClockTimer, ContractValue, Currency, Execution, Money, OrderSide, OrderType, OrderValue,
        Position, PriceIncrement, TimeInForce,
    };
    use rust_decimal::Decimal;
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

    async fn create_order_ledger(database: &Database) -> Arc<OrderLedger> {
        OrderLedger::new(Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        )))
        .await
        .unwrap()
        .into()
    }

    async fn create_broker() -> (
        Broker,
        Arc<StubExternalBrokerClient>,
        Arc<TursoTradeStore>,
        Arc<OrderLedger>,
    ) {
        let database = create_database_with_sample_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let client = Arc::new(StubExternalBrokerClient::new(
            sample_cash(),
            sample_positions(),
            vec![],
        ));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let order_ledger = create_order_ledger(&database).await;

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
                order_ledger.clone(),
                &opentelemetry::global::meter("piccat"),
            ),
            client,
            trade_store,
            order_ledger,
        )
    }

    async fn stored_values(trade_store: &TursoTradeStore, order_id: Uuid) -> Vec<OrderEventValue> {
        trade_store
            .order_ledger(order_id, LIVE_ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .1
            .iter()
            .map(|event| event.value().clone())
            .collect()
    }

    mod submit_order {
        use super::*;
        use crate::external_order_store::ExternalOrderStore;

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

            let broker = Broker::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                external_order_store.clone(),
                trade_store.clone(),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                create_order_ledger(&database).await,
                &opentelemetry::global::meter("piccat"),
            );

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
            let (broker, _, trade_store, _) = create_broker().await;

            let order = broker
                .submit_order(&sample_order_value(), "persisting an order", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(
                trade_store
                    .order_ledger(order.id(), LIVE_ACCOUNT)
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
        async fn skip_contract_rule() {
            let (broker, client, ..) = create_broker().await;

            broker
                .submit_order(&sample_order_value(), "skipping rule", LIVE_ACCOUNT)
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
                    .submit_order(&sample_order_value(), "expecting rejection", LIVE_ACCOUNT)
                    .await,
                Err(BrokerError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn record_acceptance() {
            let (broker, _, trade_store, _) = create_broker().await;

            let order = broker
                .submit_order(&sample_order_value(), "accepting an order", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(
                stored_values(&trade_store, order.id()).await,
                [OrderEventValue::Acceptance],
            );
        }

        #[tokio::test]
        async fn record_rejection_on_submission_failure() {
            let (broker, trade_store, _) = create_broker_with_client(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
            )
            .await;

            broker
                .submit_order(&sample_order_value(), "expecting rejection", LIVE_ACCOUNT)
                .await
                .unwrap_err();

            let orders = trade_store
                .orders(Timestamp::UNIX_EPOCH, Timestamp::MAX, LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(
                stored_values(&trade_store, orders[0].id()).await,
                [OrderEventValue::Rejection {
                    reason: "rejected".into(),
                }],
            );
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
                create_order_ledger(&database).await,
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
            let (broker, client, ..) = create_broker().await;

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
                create_order_ledger(&database).await,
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
                create_order_ledger(&database).await,
                &opentelemetry::global::meter("piccat"),
            );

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
        async fn delegate_for_partially_filled_order() {
            let (broker, client, _, order_ledger) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            order_ledger
                .append(
                    order.id(),
                    LIVE_ACCOUNT,
                    OrderEventValue::Execution(Execution::new(
                        "execution-1".into(),
                        0,
                        Decimal::new(15000, 2),
                        Decimal::new(1, 0),
                        Timestamp::now(),
                    )),
                )
                .await
                .unwrap();

            broker.cancel_order(order.id(), LIVE_ACCOUNT).await.unwrap();

            assert_eq!(client.cancelled_orders().await, ["stub-1".to_owned()]);
        }

        #[tokio::test]
        async fn fail_for_filled_order() {
            let (broker, client, _, order_ledger) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

            assert_eq!(
                broker.cancel_order(order.id(), LIVE_ACCOUNT).await,
                Err(BrokerError::OrderAlreadyCompleted(order.id())),
            );
            assert!(client.cancelled_orders().await.is_empty());
        }

        #[tokio::test]
        async fn fail_for_cancelled_order() {
            let (broker, client, _, order_ledger) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            order_ledger
                .append(
                    order.id(),
                    LIVE_ACCOUNT,
                    OrderEventValue::Cancellation {
                        reason: "cancelled".into(),
                    },
                )
                .await
                .unwrap();

            assert_eq!(
                broker.cancel_order(order.id(), LIVE_ACCOUNT).await,
                Err(BrokerError::OrderAlreadyCompleted(order.id())),
            );
            assert!(client.cancelled_orders().await.is_empty());
        }

        #[tokio::test]
        async fn fail_for_rejected_order() {
            let (broker, trade_store) = create_broker_with_client(
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
            )
            .await;

            broker
                .submit_order(&sample_order_value(), "expecting rejection", LIVE_ACCOUNT)
                .await
                .unwrap_err();

            let order_id = trade_store
                .orders(Timestamp::UNIX_EPOCH, Timestamp::MAX, LIVE_ACCOUNT)
                .await
                .unwrap()[0]
                .id();

            assert_eq!(
                broker.cancel_order(order_id, LIVE_ACCOUNT).await,
                Err(BrokerError::OrderAlreadyCompleted(order_id)),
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
            let (broker, client, _, order_ledger) = create_broker().await;
            let order = broker
                .submit_order(
                    &sample_order_value(),
                    "preparing for cancellation",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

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
                create_order_ledger(&database).await,
                &opentelemetry::global::meter("piccat"),
            )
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
            let account = AccountId::new(99);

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
                .submit_order(&sample_order_value(), "paper order", PAPER_ACCOUNT)
                .await
                .unwrap();

            assert!(
                order_attributes(&sample_contract_value(), &order, PAPER_ACCOUNT)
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

        async fn append_event(order_ledger: &OrderLedger, order_id: Uuid, event: OrderEventValue) {
            order_ledger
                .append(order_id, LIVE_ACCOUNT, event)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn return_order_outcome_by_id() {
            let (broker, _, trade_store, _) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(
                broker
                    .order_outcome(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .0
                    .id(),
                order.id(),
            );
        }

        #[tokio::test]
        async fn return_no_order_outcome_for_unknown_id() {
            let (broker, ..) = create_broker().await;

            assert!(
                broker
                    .order_outcome(Uuid::now_v7(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn return_no_order_outcome_for_other_account() {
            let (broker, _, trade_store, _) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(
                broker
                    .order_outcome(order.id(), PAPER_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn return_fulfillment_of_filled_order() {
            let (broker, _, trade_store, order_ledger) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

            assert_eq!(
                broker
                    .order_outcome(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                Some(Ok(sample_fulfillment())),
            );
        }

        #[tokio::test]
        async fn return_reason_of_cancelled_order() {
            let (broker, _, trade_store, order_ledger) = create_broker().await;
            let order = trade_store
                .create_order(
                    &OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(20, 0),
                        TimeInForce::Day,
                    ),
                    "querying",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;
            append_event(
                &order_ledger,
                order.id(),
                OrderEventValue::Cancellation {
                    reason: "cancelled".into(),
                },
            )
            .await;

            assert_eq!(
                broker
                    .order_outcome(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                Some(Err("cancelled".into())),
            );
        }

        #[tokio::test]
        async fn return_reason_of_rejected_order() {
            let (broker, _, trade_store, order_ledger) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            append_event(
                &order_ledger,
                order.id(),
                OrderEventValue::Rejection {
                    reason: "rejected".into(),
                },
            )
            .await;

            assert_eq!(
                broker
                    .order_outcome(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                Some(Err("rejected".into())),
            );
        }

        #[tokio::test]
        async fn return_no_outcome_for_partially_filled_order() {
            let (broker, _, trade_store, order_ledger) = create_broker().await;
            let order = trade_store
                .create_order(
                    &OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(20, 0),
                        TimeInForce::Day,
                    ),
                    "querying",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            append_event(&order_ledger, order.id(), OrderEventValue::Acceptance).await;
            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

            assert_eq!(
                broker
                    .order_outcome(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                None,
            );
        }

        #[tokio::test]
        async fn list_order_outcomes_within_range() {
            let (broker, _, trade_store, order_ledger) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

            assert_eq!(
                broker
                    .order_outcomes(
                        Timestamp::now() - Duration::from_hours(24),
                        Timestamp::now() + Duration::from_hours(24),
                        LIVE_ACCOUNT,
                    )
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|(order, outcome)| (order.id(), outcome))
                    .collect::<Vec<_>>(),
                [(order.id(), Ok(sample_fulfillment()))],
            );
        }

        #[tokio::test]
        async fn list_only_filled_cancelled_or_rejected_orders() {
            let (broker, _, trade_store, order_ledger) = create_broker().await;
            let order = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();
            let other = trade_store
                .create_order(&sample_order_value(), "querying", LIVE_ACCOUNT)
                .await
                .unwrap();

            append_event(&order_ledger, order.id(), OrderEventValue::Acceptance).await;
            append_event(
                &order_ledger,
                other.id(),
                OrderEventValue::Rejection {
                    reason: "rejected".into(),
                },
            )
            .await;

            assert_eq!(
                broker
                    .order_outcomes(Timestamp::UNIX_EPOCH, Timestamp::MAX, LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|(order, outcome)| (order.id(), outcome))
                    .collect::<Vec<_>>(),
                [(other.id(), Err("rejected".into()))],
            );
        }
    }

    mod stream_order_outcomes {
        use super::*;
        use crate::{
            OrderEventProcessor, OrderEventProcessorError, OrderLedgerError,
            external_broker_client::OrderEventEntry,
            test::{HookedTradeStore, create_order, sample_order_value, sample_time},
        };
        use core::future::ready;
        use futures::{FutureExt, poll};
        use piccat_core::{ExecutionCommission, StoreError, StubTimer};
        use tokio::time::timeout;

        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        type OrderOutcomeStream =
            BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), BrokerError>>;

        async fn create_broker_with_trade_store(
            database: &Database,
            client: Arc<StubExternalBrokerClient>,
            trade_store: Arc<dyn TradeStore + Send + Sync>,
        ) -> (Broker, Arc<OrderLedger>) {
            let timer = Arc::new(ClockTimer::new());
            let order_ledger = Arc::new(OrderLedger::new(trade_store.clone()).await.unwrap());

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
                    order_ledger.clone(),
                    &opentelemetry::global::meter("piccat"),
                ),
                order_ledger,
            )
        }

        async fn create_broker_with_times(
            times: Vec<Timestamp>,
        ) -> (Broker, Arc<HookedTradeStore>, Arc<OrderLedger>) {
            let database = create_database_with_sample_contract().await;
            let trade_store = Arc::new(HookedTradeStore::new(TursoTradeStore::new(
                database.clone(),
                Arc::new(StubTimer::new(times)),
            )));
            let (broker, order_ledger) = create_broker_with_trade_store(
                &database,
                StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![]).into(),
                trade_store.clone(),
            )
            .await;

            (broker, trade_store, order_ledger)
        }

        async fn append_event(
            order_ledger: &OrderLedger,
            order_id: Uuid,
            account: AccountId,
            event: OrderEventValue,
        ) {
            order_ledger.append(order_id, account, event).await.unwrap();
        }

        fn cancellation(reason: &str) -> OrderEventValue {
            OrderEventValue::Cancellation {
                reason: reason.into(),
            }
        }

        fn rejection() -> OrderEventValue {
            OrderEventValue::Rejection {
                reason: "rejected".into(),
            }
        }

        async fn stream_order_outcomes(broker: &Broker, since: Timestamp) -> OrderOutcomeStream {
            broker
                .stream_order_outcomes(since, LIVE_ACCOUNT)
                .await
                .unwrap()
        }

        async fn next(
            stream: &mut OrderOutcomeStream,
        ) -> Option<Result<(Uuid, Result<OrderFulfillment, String>), BrokerError>> {
            timeout(TEST_TIMEOUT, stream.next())
                .await
                .unwrap()
                .map(|result| result.map(|(order, outcome)| (order.id(), outcome)))
        }

        #[tokio::test]
        async fn yield_stored_outcomes_from_oldest_order() {
            let time = sample_time();
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![
                time,
                time + Duration::from_secs(1),
                time + Duration::from_secs(2),
                time + Duration::from_secs(3),
                time + Duration::from_secs(4),
            ])
            .await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, LIVE_ACCOUNT).await;

            fill_order(&order_ledger, other.id(), LIVE_ACCOUNT).await;
            append_event(&order_ledger, order.id(), LIVE_ACCOUNT, rejection()).await;

            let mut stream = stream_order_outcomes(&broker, time).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Err("rejected".into())))),
            );
            assert_eq!(
                next(&mut stream).await,
                Some(Ok((other.id(), Ok(sample_fulfillment())))),
            );
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn yield_outcome_of_failed_submission() {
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
            )
            .await;
            let mut stream = stream_order_outcomes(&broker, Timestamp::MAX).await;

            broker
                .submit_order(&sample_order_value(), "expecting rejection", LIVE_ACCOUNT)
                .await
                .unwrap_err();

            assert_eq!(
                next(&mut stream).await.unwrap().unwrap().1,
                Err("rejected".into()),
            );
        }

        #[tokio::test]
        async fn yield_outcome_from_processor() {
            let database = create_database_with_sample_contract().await;
            let client = Arc::new(
                [
                    OrderEventValue::Execution(Execution::new(
                        "execution-1".into(),
                        0,
                        Decimal::new(15000, 2),
                        Decimal::new(10, 0),
                        sample_time(),
                    )),
                    OrderEventValue::Commission(ExecutionCommission::new(
                        "execution-1".into(),
                        0,
                        Money::new(Decimal::new(125, 2), Currency::Usd),
                    )),
                ]
                .into_iter()
                .fold(
                    StubExternalBrokerClient::new(sample_cash(), sample_positions(), vec![])
                        .close_streams_after_items(),
                    |client, event| {
                        client.enqueue_order_event(Ok(OrderEventEntry {
                            account: LIVE_ACCOUNT,
                            external_id: "stub-1".into(),
                            order_id: None,
                            event,
                        }))
                    },
                ),
            );
            let timer = Arc::new(ClockTimer::new());
            let (broker, order_ledger) = create_broker_with_trade_store(
                &database,
                client.clone(),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
            )
            .await;
            let order = broker
                .submit_order(&sample_order_value(), "streaming", LIVE_ACCOUNT)
                .await
                .unwrap();
            let mut stream = stream_order_outcomes(&broker, Timestamp::MAX).await;

            assert_eq!(
                OrderEventProcessor::new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoExternalOrderStore::new(database, timer)),
                    order_ledger,
                    &opentelemetry::global::meter("piccat"),
                )
                .run()
                .await,
                Err(OrderEventProcessorError::StreamEnded),
            );
            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn yield_changed_outcome() {
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_outcomes(&broker, Timestamp::MAX).await;

            append_event(
                &order_ledger,
                order.id(),
                LIVE_ACCOUNT,
                cancellation("cancelled"),
            )
            .await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Err("cancelled".into())))),
            );

            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn yield_outcome_stored_before_first_poll() {
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_outcomes(&broker, Timestamp::MAX).await;

            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn yield_outcome_stored_during_read() {
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![]).await;
            let order_id = create_order(&trade_store, LIVE_ACCOUNT).await.id();

            *trade_store.after_ledgers_read.lock().await = Some(
                async move {
                    append_event(&order_ledger, order_id, LIVE_ACCOUNT, rejection()).await;

                    Ok(())
                }
                .boxed(),
            );

            assert_eq!(
                next(&mut stream_order_outcomes(&broker, Timestamp::MAX).await).await,
                Some(Ok((order_id, Err("rejected".into())))),
            );
        }

        #[tokio::test]
        async fn skip_outcomes_stored_before_since() {
            let time = sample_time();
            let (broker, trade_store, order_ledger) =
                create_broker_with_times(vec![time, time, time, time + Duration::from_secs(2)])
                    .await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, LIVE_ACCOUNT).await;

            for order in [&order, &other] {
                append_event(&order_ledger, order.id(), LIVE_ACCOUNT, rejection()).await;
            }

            let mut stream = stream_order_outcomes(&broker, time + Duration::from_secs(1)).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((other.id(), Err("rejected".into())))),
            );
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn skip_outcomes_of_other_account() {
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, PAPER_ACCOUNT).await;

            append_event(&order_ledger, other.id(), PAPER_ACCOUNT, rejection()).await;

            let mut stream = stream_order_outcomes(&broker, Timestamp::UNIX_EPOCH).await;

            append_event(
                &order_ledger,
                other.id(),
                PAPER_ACCOUNT,
                cancellation("cancelled"),
            )
            .await;
            fill_order(&order_ledger, order.id(), LIVE_ACCOUNT).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((order.id(), Ok(sample_fulfillment())))),
            );
        }

        #[tokio::test]
        async fn skip_events_of_orders_in_other_statuses() {
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let other = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_outcomes(&broker, Timestamp::MAX).await;

            append_event(
                &order_ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;
            append_event(&order_ledger, other.id(), LIVE_ACCOUNT, rejection()).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Ok((other.id(), Err("rejected".into())))),
            );
        }

        #[tokio::test]
        async fn release_store_on_drop() {
            let (broker, trade_store, _) = create_broker_with_times(vec![]).await;
            let count = Arc::strong_count(&trade_store);
            let stream = stream_order_outcomes(&broker, Timestamp::MAX).await;

            assert!(Arc::strong_count(&trade_store) > count);

            drop(stream);

            assert_eq!(Arc::strong_count(&trade_store), count);
        }

        #[tokio::test]
        async fn end_on_order_ledger_drop() {
            let (broker, _, order_ledger) = create_broker_with_times(vec![]).await;
            let mut stream = stream_order_outcomes(&broker, Timestamp::MAX).await;

            assert!(poll!(stream.next()).is_pending());

            drop((broker, order_ledger));

            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn fail_on_store_failure() {
            let (broker, trade_store, _) = create_broker_with_times(vec![]).await;

            *trade_store.after_ledgers_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                broker
                    .stream_order_outcomes(Timestamp::UNIX_EPOCH, LIVE_ACCOUNT)
                    .await
                    .err(),
                Some(BrokerError::Store("connection lost".into())),
            );
        }

        #[tokio::test]
        async fn end_with_error_on_store_failure() {
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_outcomes(&broker, Timestamp::UNIX_EPOCH).await;

            append_event(&order_ledger, order.id(), LIVE_ACCOUNT, rejection()).await;
            *trade_store.after_ledger_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                next(&mut stream).await,
                Some(Err(BrokerError::Store("connection lost".into()))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_error_on_order_ledger_failure() {
            let (broker, trade_store, order_ledger) = create_broker_with_times(vec![]).await;
            let order = create_order(&trade_store, LIVE_ACCOUNT).await;
            let mut stream = stream_order_outcomes(&broker, Timestamp::UNIX_EPOCH).await;

            append_event(&order_ledger, order.id(), LIVE_ACCOUNT, rejection()).await;
            *trade_store.after_event_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                next(&mut stream).await,
                Some(Err(BrokerError::OrderLedger(OrderLedgerError::Store(
                    StoreError::new("connection lost"),
                )))),
            );
            assert_eq!(next(&mut stream).await, None);
        }
    }

    mod contract {
        use super::*;

        #[tokio::test]
        async fn get_by_id() {
            let (broker, client, ..) = create_broker().await;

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
            let (broker, client, ..) = create_broker().await;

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
                create_order_ledger(&database).await,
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
                create_order_ledger(&database).await,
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
                create_order_ledger(&database).await,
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
            let (broker, client, ..) = create_broker().await;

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
