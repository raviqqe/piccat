//! An order outcome processor.

mod error;

pub use self::error::OrderOutcomeProcessorError;
use crate::{
    AccountId, ClientList, contract_store::ContractStore,
    external_broker_client::ExternalBrokerClient, external_order_store::ExternalOrderStore,
    order_outcome_notifier::OrderOutcomeNotifier, telemetry::order_attributes,
    trade_store::TradeStore,
};
use alloc::sync::Arc;
use core::time::Duration;
use futures::StreamExt;
use opentelemetry::metrics::{Counter, Meter};
use tokio::time::sleep;
use tracing::{info, warn};
use uuid::Uuid;

const ORDER_ID_RESOLUTION_RETRY_INTERVAL: Duration = Duration::from_millis(500);
const MAX_ORDER_ID_RESOLUTION_RETRY_COUNT: usize = 5;
const UNKNOWN_CLIENT_LABEL: &str = "unknown";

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

/// An order outcome processor.
pub struct OrderOutcomeProcessor {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    client_list: Arc<ClientList>,
    order_outcome_notifier: Arc<OrderOutcomeNotifier>,
    metrics: Metrics,
}

impl OrderOutcomeProcessor {
    /// Creates an order outcome processor.
    pub fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        external_order_store: Arc<dyn ExternalOrderStore + Send + Sync>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        client_list: Arc<ClientList>,
        order_outcome_notifier: Arc<OrderOutcomeNotifier>,
        meter: &Meter,
    ) -> Self {
        Self {
            client,
            contract_store,
            external_order_store,
            trade_store,
            client_list,
            order_outcome_notifier,
            metrics: Metrics::new(meter),
        }
    }

    /// Runs a loop.
    pub async fn run(self) -> Result<(), OrderOutcomeProcessorError> {
        let mut stream = self.client.order_outcomes().await?;

        // TODO Handle cancellation after partial fill.
        while let Some(entry) = stream.next().await.transpose()? {
            let order_id = resolve_order_id(
                self.external_order_store.as_ref(),
                &entry.external_id,
                entry.account,
            )
            .await?;

            let created = self
                .trade_store
                .update_order_outcome(order_id, &entry.outcome)
                .await?;

            self.order_outcome_notifier.notify(entry.account, order_id);

            if !created {
                continue;
            }

            let submission = self
                .trade_store
                .order_submission(order_id)
                .await?
                .ok_or(OrderOutcomeProcessorError::OrderNotFound(order_id))?;
            let order = submission.order();
            let attributes = order_attributes(
                &self.contract_store.get(order.contract_id()).await?,
                order,
                entry.account,
                self.client_list
                    .client(&submission.client())
                    .map_or(UNKNOWN_CLIENT_LABEL, |client| client.label()),
            );

            match &entry.outcome {
                Ok(fulfillment) => {
                    self.metrics.orders_fulfilled.add(1, &attributes);
                    self.metrics
                        .order_quantity_fulfilled
                        .add(fulfillment.quantity().try_into()?, &attributes);

                    info!(
                        order_id = %order.id(),
                        client_id = %submission.client(),
                        price = %fulfillment.price(),
                        quantity = %fulfillment.quantity(),
                        commission = %fulfillment.commission(),
                        commission_currency = %fulfillment.commission_currency(),
                        "order fulfilled",
                    );
                }
                Err(error) => {
                    self.metrics.orders_cancelled.add(1, &attributes);
                    self.metrics
                        .order_quantity_cancelled
                        .add(order.quantity().try_into()?, &attributes);

                    warn!(
                        order_id = %order.id(),
                        client_id = %submission.client(),
                        %error,
                        "order cancelled",
                    );
                }
            }
        }

        Err(OrderOutcomeProcessorError::StreamEnded)
    }
}

async fn resolve_order_id(
    external_order_store: &(dyn ExternalOrderStore + Send + Sync),
    external_id: &str,
    account: AccountId,
) -> Result<Uuid, OrderOutcomeProcessorError> {
    for _ in 0..=MAX_ORDER_ID_RESOLUTION_RETRY_COUNT {
        if let Some(id) = external_order_store
            .resolve_id(external_id, account)
            .await?
        {
            return Ok(id);
        }

        sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL).await;
    }

    Err(OrderOutcomeProcessorError::ExternalOrderNotFound(
        external_id.to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ClientId, TursoContractStore, TursoExternalOrderStore, TursoTradeStore,
        external_broker_client::{
            ExternalBrokerClientError, ExternalOrder, OrderOutcomeEntry, StubExternalBrokerClient,
        },
        store::turso::create_test_database,
        test::{
            LIVE_ACCOUNT, SAMPLE_CLIENT_ID, counter_value, create_client_list, meter_provider,
            sample_contract,
        },
    };
    use core::iter::from_fn;
    use opentelemetry::{KeyValue, metrics::MeterProvider};
    use piccat_core::{
        BrokerKind, ClockTimer, ContractValue, Currency, LocalSigner, OrderFulfillment, OrderSide,
        OrderType, OrderValue, Signer, TimeInForce, test::ED25519_KEY,
    };
    use rust_decimal::Decimal;
    use turso::Database;

    #[expect(clippy::inconsistent_digit_grouping)]
    fn sample_fulfillment() -> OrderFulfillment {
        OrderFulfillment::new(
            Decimal::new(150_25, 2),
            Decimal::new(1, 0),
            Decimal::new(1_25, 2),
            Currency::Usd,
        )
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

    async fn register_external_order(
        trade_store: &TursoTradeStore,
        external_order_store: &TursoExternalOrderStore,
        external_id: &str,
    ) -> Uuid {
        register_external_order_for_client(
            trade_store,
            external_order_store,
            external_id,
            SAMPLE_CLIENT_ID.parse().unwrap(),
        )
        .await
    }

    async fn register_external_order_for_client(
        trade_store: &TursoTradeStore,
        external_order_store: &TursoExternalOrderStore,
        external_id: &str,
        client: ClientId,
    ) -> Uuid {
        let order = trade_store
            .create_order(
                Uuid::now_v7(),
                &OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Market,
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                "registering for external order lookup",
                client,
                LIVE_ACCOUNT,
            )
            .await
            .unwrap()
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

    fn create_processor(
        client: Arc<StubExternalBrokerClient>,
        database: &Database,
        external_order_store: Arc<TursoExternalOrderStore>,
        trade_store: Arc<TursoTradeStore>,
    ) -> OrderOutcomeProcessor {
        create_processor_with_notifier(
            client,
            database,
            external_order_store,
            trade_store,
            OrderOutcomeNotifier::new().into(),
        )
    }

    fn create_processor_with_notifier(
        client: Arc<StubExternalBrokerClient>,
        database: &Database,
        external_order_store: Arc<TursoExternalOrderStore>,
        trade_store: Arc<TursoTradeStore>,
        order_outcome_notifier: Arc<OrderOutcomeNotifier>,
    ) -> OrderOutcomeProcessor {
        create_processor_with_meter(
            client,
            database,
            external_order_store,
            trade_store,
            order_outcome_notifier,
            &opentelemetry::global::meter("piccat"),
        )
    }

    fn create_processor_with_meter(
        client: Arc<StubExternalBrokerClient>,
        database: &Database,
        external_order_store: Arc<TursoExternalOrderStore>,
        trade_store: Arc<TursoTradeStore>,
        order_outcome_notifier: Arc<OrderOutcomeNotifier>,
        meter: &Meter,
    ) -> OrderOutcomeProcessor {
        OrderOutcomeProcessor::new(
            client,
            Arc::new(TursoContractStore::new(database.clone())),
            external_order_store,
            trade_store,
            create_client_list(&[("foo", &ED25519_KEY)]).into(),
            order_outcome_notifier,
            meter,
        )
    }

    #[tokio::test]
    async fn persist_fulfillment_outcome() {
        let database = create_database_with_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let order_id = register_external_order(&trade_store, &external_order_store, "ext-1").await;
        let processor = create_processor(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .close_streams_after_items()
                .enqueue_order_outcome(Ok(OrderOutcomeEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "ext-1".into(),
                    outcome: Ok(sample_fulfillment()),
                }))
                .into(),
            &database,
            external_order_store.clone(),
            trade_store.clone(),
        );

        assert_eq!(
            processor.run().await,
            Err(OrderOutcomeProcessorError::StreamEnded),
        );
        assert_eq!(
            trade_store
                .order_outcome(order_id, LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap()
                .1,
            Some(Ok(sample_fulfillment())),
        );
    }

    #[tokio::test]
    async fn persist_failure_outcome() {
        let database = create_database_with_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let order_id = register_external_order(&trade_store, &external_order_store, "ext-2").await;
        let processor = create_processor(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .close_streams_after_items()
                .enqueue_order_outcome(Ok(OrderOutcomeEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "ext-2".into(),
                    outcome: Err("rejected".into()),
                }))
                .into(),
            &database,
            external_order_store.clone(),
            trade_store.clone(),
        );

        processor.run().await.unwrap_err();

        assert_eq!(
            trade_store
                .order_outcome(order_id, LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap()
                .1,
            Some(Err("rejected".into())),
        );
    }

    #[tokio::test]
    async fn tag_metrics_with_client_label() {
        for (client_id, label) in [
            (
                ClientId::from(LocalSigner::from_pem(&ED25519_KEY).unwrap().public_key()),
                "foo",
            ),
            (SAMPLE_CLIENT_ID.parse().unwrap(), "unknown"),
        ] {
            let database = create_database_with_contract().await;
            let timer = Arc::new(ClockTimer::new());
            let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
            let external_order_store =
                Arc::new(TursoExternalOrderStore::new(database.clone(), timer));
            let (provider, exporter) = meter_provider();

            register_external_order_for_client(
                &trade_store,
                &external_order_store,
                "ext-1",
                client_id,
            )
            .await;

            create_processor_with_meter(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .close_streams_after_items()
                    .enqueue_order_outcome(Ok(OrderOutcomeEntry {
                        account: LIVE_ACCOUNT,
                        external_id: "ext-1".into(),
                        outcome: Ok(sample_fulfillment()),
                    }))
                    .into(),
                &database,
                external_order_store,
                trade_store,
                OrderOutcomeNotifier::new().into(),
                &provider.meter("test"),
            )
            .run()
            .await
            .unwrap_err();

            provider.force_flush().unwrap();

            assert_eq!(
                counter_value(
                    &exporter,
                    "orders.fulfilled",
                    &[KeyValue::new("client", label)],
                ),
                Some(1),
            );
        }
    }

    #[tokio::test]
    async fn notify_new_outcome() {
        let database = create_database_with_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let order_id = register_external_order(&trade_store, &external_order_store, "ext-3").await;
        let notifier = Arc::new(OrderOutcomeNotifier::new());
        let mut receiver = notifier.subscribe();
        let processor = create_processor_with_notifier(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .close_streams_after_items()
                .enqueue_order_outcome(Ok(OrderOutcomeEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "ext-3".into(),
                    outcome: Ok(sample_fulfillment()),
                }))
                .into(),
            &database,
            external_order_store,
            trade_store,
            notifier,
        );

        processor.run().await.unwrap_err();

        assert_eq!(
            from_fn(|| receiver.try_recv().ok()).collect::<Vec<_>>(),
            [(LIVE_ACCOUNT, order_id)],
        );
    }

    #[tokio::test]
    async fn notify_replaced_outcome() {
        let database = create_database_with_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let order_id = register_external_order(&trade_store, &external_order_store, "ext-4").await;
        let notifier = Arc::new(OrderOutcomeNotifier::new());
        let mut receiver = notifier.subscribe();
        let processor = create_processor_with_notifier(
            ["transient outage", "insufficient funds"]
                .into_iter()
                .fold(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .close_streams_after_items(),
                    |client, message| {
                        client.enqueue_order_outcome(Ok(OrderOutcomeEntry {
                            account: LIVE_ACCOUNT,
                            external_id: "ext-4".into(),
                            outcome: Err(message.into()),
                        }))
                    },
                )
                .into(),
            &database,
            external_order_store,
            trade_store.clone(),
            notifier,
        );

        processor.run().await.unwrap_err();

        assert_eq!(
            trade_store
                .order_outcome(order_id, LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap()
                .1,
            Some(Err("insufficient funds".into())),
        );
        assert_eq!(
            from_fn(|| receiver.try_recv().ok()).collect::<Vec<_>>(),
            [(LIVE_ACCOUNT, order_id); 2],
        );
    }

    #[tokio::test]
    async fn retry_until_external_id_resolves() {
        let database = create_database_with_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let processor = create_processor(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .close_streams_after_items()
                .enqueue_order_outcome(Ok(OrderOutcomeEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "delayed".into(),
                    outcome: Ok(sample_fulfillment()),
                }))
                .into(),
            &database,
            external_order_store.clone(),
            trade_store.clone(),
        );

        let (result, order_id) = tokio::join!(processor.run(), async {
            sleep(ORDER_ID_RESOLUTION_RETRY_INTERVAL / 2).await;
            register_external_order(&trade_store, &external_order_store, "delayed").await
        });

        assert_eq!(result, Err(OrderOutcomeProcessorError::StreamEnded));
        assert_eq!(
            trade_store
                .order_outcome(order_id, LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap()
                .1,
            Some(Ok(sample_fulfillment())),
        );
    }

    #[tokio::test]
    async fn fail_for_unresolvable_external_id() {
        let database = create_database_with_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let processor = create_processor(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_order_outcome(Ok(OrderOutcomeEntry {
                    account: LIVE_ACCOUNT,
                    external_id: "missing".into(),
                    outcome: Ok(sample_fulfillment()),
                }))
                .into(),
            &database,
            external_order_store,
            trade_store,
        );

        assert_eq!(
            processor.run().await,
            Err(OrderOutcomeProcessorError::ExternalOrderNotFound(
                "missing".into(),
            )),
        );
    }

    #[tokio::test]
    async fn propagate_client_error() {
        let database = create_database_with_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let processor = create_processor(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_order_outcome(Err(ExternalBrokerClientError::new("connection lost")))
                .into(),
            &database,
            external_order_store,
            trade_store,
        );

        assert!(matches!(
            processor.run().await,
            Err(OrderOutcomeProcessorError::Client(_)),
        ));
    }
}
