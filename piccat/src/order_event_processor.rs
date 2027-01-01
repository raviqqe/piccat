//! An order event processor.

mod error;

pub use self::error::OrderEventProcessorError;
use crate::{
    AccountId,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalOrder, OrderEventEntry},
    external_order_store::ExternalOrderStore,
    order_ledger::{OrderLedger, OrderLedgerError, OrderTransition},
    telemetry::order_attributes,
};
use alloc::sync::Arc;
use core::time::Duration;
use futures::StreamExt;
use opentelemetry::metrics::{Counter, Meter};
use piccat_core::{OrderFulfillment, OrderOutcome, OrderStatus};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::time::sleep;
use tracing::{info, warn};
use uuid::Uuid;

const ORDER_ID_RESOLUTION_RETRY_INTERVAL: Duration = Duration::from_millis(500);
const MAX_ORDER_ID_RESOLUTION_RETRY_COUNT: usize = 5;

struct Metrics {
    orders_fulfilled: Counter<u64>,
    orders_cancelled: Counter<u64>,
    order_quantity_fulfilled: Counter<f64>,
    order_quantity_cancelled: Counter<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            orders_fulfilled: meter.u64_counter("orders.fulfilled").build(),
            orders_cancelled: meter.u64_counter("orders.cancelled").build(),
            order_quantity_fulfilled: meter.f64_counter("order_quantity.fulfilled").build(),
            order_quantity_cancelled: meter.f64_counter("order_quantity.cancelled").build(),
        }
    }
}

/// An order event processor.
pub struct OrderEventProcessor {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
    order_ledger: Arc<OrderLedger>,
    metrics: Metrics,
}

impl OrderEventProcessor {
    /// Creates an order event processor.
    pub fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
        order_ledger: Arc<OrderLedger>,
        meter: &Meter,
    ) -> Self {
        Self {
            client,
            contract_store,
            external_order_store,
            order_ledger,
            metrics: Metrics::new(meter),
        }
    }

    /// Runs a loop.
    pub async fn run(self) -> Result<(), OrderEventProcessorError> {
        let mut stream = self.client.order_events().await?;

        while let Some(entry) = stream.next().await.transpose()? {
            let account = entry.account;

            if let Some(transition) = self.append(entry).await? {
                self.record_transition(&transition, account).await?;
            }
        }

        Err(OrderEventProcessorError::StreamEnded)
    }

    async fn append(
        &self,
        entry: OrderEventEntry,
    ) -> Result<Option<OrderTransition>, OrderEventProcessorError> {
        if let Some(order_id) = resolve_order_id(
            self.external_order_store.as_ref(),
            &entry.external_id,
            entry.account,
        )
        .await?
        {
            return Ok(self
                .order_ledger
                .append(order_id, entry.account, entry.event)
                .await?);
        }

        let Some(order_id) = entry.order_id else {
            warn!(
                account = %entry.account,
                external_id = entry.external_id,
                "order event for unknown order",
            );

            return Ok(None);
        };

        let transition = match self
            .order_ledger
            .append(order_id, entry.account, entry.event)
            .await
        {
            Err(OrderLedgerError::OrderNotFound(_)) => {
                warn!(
                    account = %entry.account,
                    external_id = entry.external_id,
                    %order_id,
                    "order event for unknown order",
                );

                return Ok(None);
            }
            result => result?,
        };

        // The submission of an order might have stopped after its broker took the order.
        if self.external_order_store.get(order_id).await?.is_none() {
            info!(
                external_id = entry.external_id,
                %order_id,
                "recovering external order",
            );

            self.external_order_store
                .create(
                    order_id,
                    &ExternalOrder::new(entry.external_id, self.client.broker(), Value::Null),
                )
                .await?;
        }

        Ok(transition)
    }

    async fn record_transition(
        &self,
        transition: &OrderTransition,
        account: AccountId,
    ) -> Result<(), OrderEventProcessorError> {
        let order = transition.order();
        let before = transition.before();
        let after = transition.after();
        let attributes = order_attributes(
            &self.contract_store.get(order.contract_id()).await?,
            order,
            account,
        );
        let quantity = executed_quantity(after) - executed_quantity(before);

        // A corrected execution can lower an executed quantity.
        if quantity > Decimal::ZERO {
            self.metrics
                .order_quantity_fulfilled
                .add(quantity.try_into()?, &attributes);
        }

        if let Some(fulfillment) = after.fulfillment()
            && after.status() == OrderStatus::Filled
            && before.status() != OrderStatus::Filled
        {
            self.metrics.orders_fulfilled.add(1, &attributes);

            info!(
                order_id = %order.id(),
                price = %fulfillment.price(),
                quantity = %fulfillment.quantity(),
                "order fulfilled",
            );
        } else if let Some(reason) = after.reason()
            && is_cancelled(after.status())
            && !is_cancelled(before.status())
        {
            self.metrics.orders_cancelled.add(1, &attributes);
            self.metrics.order_quantity_cancelled.add(
                order
                    .quantity()
                    .saturating_sub(executed_quantity(after))
                    .try_into()?,
                &attributes,
            );

            warn!(order_id = %order.id(), reason, "order cancelled");
        }

        Ok(())
    }
}

async fn resolve_order_id(
    external_order_store: &(dyn ExternalOrderStore + Send + Sync),
    external_id: &str,
    account: AccountId,
) -> Result<Option<Uuid>, OrderEventProcessorError> {
    for _ in 0..=MAX_ORDER_ID_RESOLUTION_RETRY_COUNT {
        if let Some(id) = external_order_store
            .resolve_id(external_id, account)
            .await?
        {
            return Ok(Some(id));
        }

        sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL).await;
    }

    Ok(None)
}

fn executed_quantity(outcome: &OrderOutcome) -> Decimal {
    outcome
        .fulfillment()
        .map(OrderFulfillment::quantity)
        .unwrap_or_default()
}

const fn is_cancelled(status: OrderStatus) -> bool {
    matches!(status, OrderStatus::Cancelled | OrderStatus::Rejected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoExternalOrderStore, TursoTradeStore,
        external_broker_client::{ExternalBrokerClientError, StubExternalBrokerClient},
        store::turso::create_test_database,
        test::{
            LIVE_ACCOUNT, PAPER_ACCOUNT, counter_value, f64_counter_value, meter_provider,
            sample_contract, sample_time,
        },
        trade_store::TradeStore,
    };
    use opentelemetry::{KeyValue, metrics::MeterProvider};
    use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    use piccat_core::{
        BrokerKind, ClockTimer, ContractValue, Currency, Execution, ExecutionCommission, Money,
        OrderEventValue, OrderSide, OrderType, OrderValue, TimeInForce,
    };
    use tokio::join;
    use turso::Database;

    fn execution(id: &str, revision: u32, quantity: i64) -> OrderEventValue {
        OrderEventValue::Execution(Execution::new(
            id.into(),
            revision,
            Decimal::new(150, 0),
            Decimal::new(quantity, 0),
            sample_time(),
        ))
    }

    fn commission(execution_id: &str, currency: Currency) -> OrderEventValue {
        OrderEventValue::Commission(ExecutionCommission::new(
            execution_id.into(),
            0,
            Money::new(Decimal::new(125, 2), currency),
        ))
    }

    fn cancellation() -> OrderEventValue {
        OrderEventValue::Cancellation {
            reason: "cancelled".into(),
        }
    }

    fn rejection() -> OrderEventValue {
        OrderEventValue::Rejection {
            reason: "rejected".into(),
        }
    }

    fn entry(
        external_id: &str,
        event: OrderEventValue,
    ) -> Result<OrderEventEntry, ExternalBrokerClientError> {
        Ok(OrderEventEntry {
            account: LIVE_ACCOUNT,
            external_id: external_id.into(),
            order_id: None,
            event,
        })
    }

    fn entry_with_order_id(
        external_id: &str,
        order_id: Uuid,
        event: OrderEventValue,
    ) -> Result<OrderEventEntry, ExternalBrokerClientError> {
        entry(external_id, event).map(|entry| OrderEventEntry {
            order_id: Some(order_id),
            ..entry
        })
    }

    async fn create_database_with_contract() -> Database {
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

    async fn create_order(
        trade_store: &TursoTradeStore,
        account: AccountId,
        quantity: Decimal,
    ) -> Uuid {
        trade_store
            .create_order(
                &OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Market,
                    quantity,
                    TimeInForce::Day,
                ),
                "creating an order",
                account,
            )
            .await
            .unwrap()
            .id()
    }

    async fn register_external_order(
        database: &Database,
        trade_store: &TursoTradeStore,
        external_id: &str,
        quantity: Decimal,
    ) -> Uuid {
        let order_id = create_order(trade_store, LIVE_ACCOUNT, quantity).await;

        TursoExternalOrderStore::new(database.clone(), Arc::new(ClockTimer::new()))
            .create(
                order_id,
                &ExternalOrder::new(external_id.into(), BrokerKind::Stub, Value::Null),
            )
            .await
            .unwrap();

        order_id
    }

    async fn stored_external_order(database: &Database, order_id: Uuid) -> Option<ExternalOrder> {
        TursoExternalOrderStore::new(database.clone(), Arc::new(ClockTimer::new()))
            .get(order_id)
            .await
            .unwrap()
    }

    fn create_processor(
        client: StubExternalBrokerClient,
        database: &Database,
        order_ledger: Arc<OrderLedger>,
        meter: &Meter,
    ) -> OrderEventProcessor {
        OrderEventProcessor::new(
            Arc::new(client),
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            order_ledger,
            meter,
        )
    }

    async fn run_processor(
        database: &Database,
        trade_store: Arc<TursoTradeStore>,
        entries: Vec<Result<OrderEventEntry, ExternalBrokerClientError>>,
    ) -> Result<(), OrderEventProcessorError> {
        create_processor(
            entries.into_iter().fold(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .close_streams_after_items(),
                StubExternalBrokerClient::enqueue_order_event,
            ),
            database,
            OrderLedger::new(trade_store).await.unwrap().into(),
            &opentelemetry::global::meter("piccat"),
        )
        .run()
        .await
    }

    fn create_client(events: Vec<OrderEventValue>) -> StubExternalBrokerClient {
        events.into_iter().fold(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .close_streams_after_items(),
            |client, event| client.enqueue_order_event(entry("ext-1", event)),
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

    async fn process_events(
        quantity: Decimal,
        events: Vec<OrderEventValue>,
    ) -> (Vec<OrderEventValue>, InMemoryMetricExporter) {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id = register_external_order(&database, &trade_store, "ext-1", quantity).await;
        let (provider, exporter) = meter_provider();

        assert_eq!(
            create_processor(
                create_client(events),
                &database,
                OrderLedger::new(trade_store.clone()).await.unwrap().into(),
                &provider.meter("piccat"),
            )
            .run()
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        provider.force_flush().unwrap();

        (stored_values(&trade_store, order_id).await, exporter)
    }

    #[tokio::test]
    async fn append_events() {
        let (values, _) = process_events(
            Decimal::new(10, 0),
            vec![OrderEventValue::Acceptance, execution("execution-1", 0, 10)],
        )
        .await;

        assert_eq!(
            values,
            [OrderEventValue::Acceptance, execution("execution-1", 0, 10)],
        );
    }

    #[tokio::test]
    async fn skip_duplicate_event() {
        let (values, _) = process_events(
            Decimal::new(10, 0),
            vec![OrderEventValue::Acceptance, OrderEventValue::Acceptance],
        )
        .await;

        assert_eq!(values, [OrderEventValue::Acceptance]);
    }

    #[tokio::test]
    async fn retry_until_external_id_resolves() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let processor = create_processor(
            create_client(vec![OrderEventValue::Acceptance]),
            &database,
            OrderLedger::new(trade_store.clone()).await.unwrap().into(),
            &opentelemetry::global::meter("piccat"),
        );

        let (result, order_id) = join!(processor.run(), async {
            sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL / 2).await;
            register_external_order(&database, &trade_store, "ext-1", Decimal::new(10, 0)).await
        });

        assert_eq!(result, Err(OrderEventProcessorError::StreamEnded));
        assert_eq!(
            stored_values(&trade_store, order_id).await,
            [OrderEventValue::Acceptance],
        );
    }

    #[tokio::test]
    async fn skip_event_for_unknown_order() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id =
            register_external_order(&database, &trade_store, "ext-1", Decimal::new(10, 0)).await;

        assert_eq!(
            run_processor(
                &database,
                trade_store.clone(),
                vec![
                    entry("ext-2", OrderEventValue::Acceptance),
                    entry("ext-1", OrderEventValue::Acceptance),
                ],
            )
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        assert_eq!(
            stored_values(&trade_store, order_id).await,
            [OrderEventValue::Acceptance],
        );
    }

    #[tokio::test]
    async fn append_event_by_order_id() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id = create_order(&trade_store, LIVE_ACCOUNT, Decimal::new(10, 0)).await;

        assert_eq!(
            run_processor(
                &database,
                trade_store.clone(),
                vec![entry_with_order_id(
                    "ext-1",
                    order_id,
                    OrderEventValue::Acceptance,
                )],
            )
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        assert_eq!(
            stored_values(&trade_store, order_id).await,
            [OrderEventValue::Acceptance],
        );
    }

    #[tokio::test]
    async fn store_missing_external_order() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id = create_order(&trade_store, LIVE_ACCOUNT, Decimal::new(10, 0)).await;

        assert_eq!(
            run_processor(
                &database,
                trade_store,
                vec![entry_with_order_id(
                    "ext-1",
                    order_id,
                    OrderEventValue::Acceptance,
                )],
            )
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        assert_eq!(
            stored_external_order(&database, order_id).await,
            Some(ExternalOrder::new(
                "ext-1".into(),
                BrokerKind::Stub,
                Value::Null
            )),
        );
    }

    #[tokio::test]
    async fn keep_stored_external_order() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id =
            register_external_order(&database, &trade_store, "ext-1", Decimal::new(10, 0)).await;

        assert_eq!(
            run_processor(
                &database,
                trade_store.clone(),
                vec![entry_with_order_id(
                    "ext-2",
                    order_id,
                    OrderEventValue::Acceptance,
                )],
            )
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        assert_eq!(
            stored_values(&trade_store, order_id).await,
            [OrderEventValue::Acceptance],
        );
        assert_eq!(
            stored_external_order(&database, order_id).await,
            Some(ExternalOrder::new(
                "ext-1".into(),
                BrokerKind::Stub,
                Value::Null
            )),
        );
    }

    #[tokio::test]
    async fn prefer_external_id_to_order_id() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id =
            register_external_order(&database, &trade_store, "ext-1", Decimal::new(10, 0)).await;
        let other_order_id = create_order(&trade_store, LIVE_ACCOUNT, Decimal::new(10, 0)).await;

        assert_eq!(
            run_processor(
                &database,
                trade_store.clone(),
                vec![entry_with_order_id(
                    "ext-1",
                    other_order_id,
                    OrderEventValue::Acceptance,
                )],
            )
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        assert_eq!(
            stored_values(&trade_store, order_id).await,
            [OrderEventValue::Acceptance],
        );
        assert_eq!(stored_values(&trade_store, other_order_id).await, []);
        assert_eq!(stored_external_order(&database, other_order_id).await, None);
    }

    #[tokio::test]
    async fn skip_event_for_unknown_order_id() {
        let database = create_database_with_contract().await;
        let order_id = Uuid::now_v7();

        assert_eq!(
            run_processor(
                &database,
                Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )),
                vec![entry_with_order_id(
                    "ext-1",
                    order_id,
                    OrderEventValue::Acceptance,
                )],
            )
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        assert_eq!(stored_external_order(&database, order_id).await, None);
    }

    #[tokio::test]
    async fn skip_event_for_order_id_of_other_account() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id = create_order(&trade_store, PAPER_ACCOUNT, Decimal::new(10, 0)).await;

        assert_eq!(
            run_processor(
                &database,
                trade_store,
                vec![entry_with_order_id(
                    "ext-1",
                    order_id,
                    OrderEventValue::Acceptance,
                )],
            )
            .await,
            Err(OrderEventProcessorError::StreamEnded),
        );
        assert_eq!(stored_external_order(&database, order_id).await, None);
    }

    #[tokio::test]
    async fn propagate_client_error() {
        let database = create_database_with_contract().await;

        assert_eq!(
            create_processor(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_order_event(Err(ExternalBrokerClientError::new("connection lost"))),
                &database,
                OrderLedger::new(Arc::new(TursoTradeStore::new(
                    database.clone(),
                    Arc::new(ClockTimer::new()),
                )))
                .await
                .unwrap()
                .into(),
                &opentelemetry::global::meter("piccat"),
            )
            .run()
            .await,
            Err(OrderEventProcessorError::Client(
                ExternalBrokerClientError::new("connection lost"),
            )),
        );
    }

    #[tokio::test]
    async fn propagate_order_ledger_error() {
        let database = create_database_with_contract().await;
        let trade_store = Arc::new(TursoTradeStore::new(
            database.clone(),
            Arc::new(ClockTimer::new()),
        ));
        let order_id =
            register_external_order(&database, &trade_store, "ext-1", Decimal::new(10, 0)).await;

        assert_eq!(
            create_processor(
                create_client(vec![
                    commission("execution-1", Currency::Usd),
                    commission("execution-2", Currency::Jpy),
                ]),
                &database,
                OrderLedger::new(trade_store).await.unwrap().into(),
                &opentelemetry::global::meter("piccat"),
            )
            .run()
            .await,
            Err(OrderEventProcessorError::OrderLedger(
                OrderLedgerError::CommissionCurrencyMismatch {
                    order_id,
                    currency: Currency::Jpy,
                },
            )),
        );
    }

    mod metrics {
        use super::*;

        #[tokio::test]
        async fn count_fulfilled_order() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    OrderEventValue::Acceptance,
                    execution("execution-1", 0, 10),
                    commission("execution-1", Currency::Usd),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.fulfilled", &[]),
                Some(10.0),
            );
            assert_eq!(counter_value(&exporter, "orders.cancelled", &[]), None);
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                None,
            );
        }

        #[tokio::test]
        async fn tag_metrics_with_order() {
            let (_, exporter) =
                process_events(Decimal::new(10, 0), vec![execution("execution-1", 0, 10)]).await;

            assert_eq!(
                counter_value(
                    &exporter,
                    "orders.fulfilled",
                    &[
                        KeyValue::new("symbol", "AAPL"),
                        KeyValue::new("exchange", "SMART"),
                        KeyValue::new("side", "buy"),
                        KeyValue::new("account", LIVE_ACCOUNT.to_string()),
                    ],
                ),
                Some(1),
            );
        }

        #[tokio::test]
        async fn count_partial_fill() {
            let (_, exporter) =
                process_events(Decimal::new(10, 0), vec![execution("execution-1", 0, 4)]).await;

            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), None);
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.fulfilled", &[]),
                Some(4.0),
            );
        }

        #[tokio::test]
        async fn count_partial_fills_of_fulfilled_order() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    execution("execution-1", 0, 4),
                    execution("execution-2", 0, 6),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.fulfilled", &[]),
                Some(10.0),
            );
        }

        #[tokio::test]
        async fn skip_decrease_of_executed_quantity() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    execution("execution-1", 0, 10),
                    execution("execution-1", 1, 4),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.fulfilled", &[]),
                Some(10.0),
            );
        }

        #[tokio::test]
        async fn count_fulfillment_again_after_correction() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    execution("execution-1", 0, 10),
                    execution("execution-1", 1, 4),
                    execution("execution-2", 0, 6),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), Some(2));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.fulfilled", &[]),
                Some(16.0),
            );
        }

        #[tokio::test]
        async fn count_cancelled_order() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    OrderEventValue::Acceptance,
                    execution("execution-1", 0, 4),
                    cancellation(),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.cancelled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                Some(6.0),
            );
            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), None);
        }

        #[tokio::test]
        async fn count_rejected_order_as_cancelled() {
            let (_, exporter) = process_events(Decimal::new(10, 0), vec![rejection()]).await;

            assert_eq!(counter_value(&exporter, "orders.cancelled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                Some(10.0),
            );
        }

        #[tokio::test]
        async fn count_cancellation_after_rejection_once() {
            let (_, exporter) =
                process_events(Decimal::new(10, 0), vec![rejection(), cancellation()]).await;

            assert_eq!(counter_value(&exporter, "orders.cancelled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                Some(10.0),
            );
        }

        #[tokio::test]
        async fn count_fulfillment_after_cancellation() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    execution("execution-1", 0, 4),
                    cancellation(),
                    execution("execution-2", 0, 6),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.cancelled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                Some(6.0),
            );
            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.fulfilled", &[]),
                Some(10.0),
            );
        }

        #[tokio::test]
        async fn count_cancellation_after_correction_of_fulfillment() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    execution("execution-1", 0, 10),
                    cancellation(),
                    execution("execution-1", 1, 4),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), Some(1));
            assert_eq!(counter_value(&exporter, "orders.cancelled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                Some(6.0),
            );
        }

        #[tokio::test]
        async fn skip_duplicate_execution() {
            let (_, exporter) = process_events(
                Decimal::new(10, 0),
                vec![
                    execution("execution-1", 0, 10),
                    execution("execution-1", 0, 10),
                ],
            )
            .await;

            assert_eq!(counter_value(&exporter, "orders.fulfilled", &[]), Some(1));
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.fulfilled", &[]),
                Some(10.0),
            );
        }

        #[tokio::test]
        async fn skip_rejection_appended_elsewhere() {
            let database = create_database_with_contract().await;
            let trade_store = Arc::new(TursoTradeStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            ));
            let order_id =
                register_external_order(&database, &trade_store, "ext-1", Decimal::new(10, 0))
                    .await;
            let order_ledger = Arc::new(OrderLedger::new(trade_store).await.unwrap());
            let (provider, exporter) = meter_provider();

            order_ledger
                .append(order_id, LIVE_ACCOUNT, rejection())
                .await
                .unwrap();

            create_processor(
                create_client(vec![rejection()]),
                &database,
                order_ledger,
                &provider.meter("piccat"),
            )
            .run()
            .await
            .unwrap_err();
            provider.force_flush().unwrap();

            assert_eq!(counter_value(&exporter, "orders.cancelled", &[]), None);
            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                None,
            );
        }

        #[tokio::test]
        async fn count_unfilled_quantity_of_maximum_order() {
            let (_, exporter) = process_events(
                Decimal::MAX,
                vec![execution("execution-1", 0, 1), cancellation()],
            )
            .await;

            assert_eq!(
                f64_counter_value(&exporter, "order_quantity.cancelled", &[]),
                Some((Decimal::MAX - Decimal::ONE).try_into().unwrap()),
            );
        }
    }
}
