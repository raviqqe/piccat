use crate::{
    AccountId, BarCalculator, Broker, ClientList, ContractNewsProvider, MarketDataProvider,
    MarketDepthProvider, OrderLedger, TursoBarStore, TursoContractStore, TursoExternalOrderStore,
    TursoNewsStore, TursoPriceTickStore, TursoSizeTickStore, TursoSubscriptionStore,
    TursoTradeStore,
    contract_store::ContractStore,
    external_broker_client::{ContractRule, StubExternalBrokerClient},
    grpc::{Authenticator, BrokerService, client_token::sign_token, proto},
    run_turso_migrations,
    trade_store::TradeStore,
};
use alloc::sync::Arc;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use core::future::pending;
use futures::future::BoxFuture;
use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use jiff::{Timestamp, civil::date};
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData, Sum},
};
use piccat_core::{
    ClockTimer, Contract, ContractId, ContractValue, Currency, Execution, ExecutionCommission,
    LocalSigner, Money, Order, OrderEvent, OrderEventValue, OrderFulfillment, OrderSide, OrderType,
    OrderValue, PriceIncrement, PublicKey, StoreError, Tick, TickSet, TickType, TimeInForce,
    TradingDay, TradingSession, TransientJobProcessor,
    test::{ED25519_KEY, encode_public_key},
};
use rust_decimal::Decimal;
use tokio::sync::Mutex;
use uuid::Uuid;

// The sample client ID is equal to a digest of the sample public key by OpenSSL, but in the
// URL-safe alphabet without padding:
//
// ```sh
// openssl dgst -sha256 -binary <public key in DER> | openssl base64
// ```
pub const SAMPLE_CLIENT_ID: &str = "ni:///sha-256;rqUpCViYxz_FjWcsThC-qUozQJ7ne5xL9UPPL7Actt8";
pub const OTHER_CLIENT_ID: &str = "ni:///sha-256;jhstY_Y_uHZFICekFgnLlQS-UH66nIZ-ZM3ARJ7Vgrw";
pub const SAMPLE_SYMBOL: &str = "AAPL";
pub const SAMPLE_EXCHANGE: &str = "SMART";
pub const LIVE_ACCOUNT: AccountId = AccountId::new(1);
pub const PAPER_ACCOUNT: AccountId = AccountId::new(2);

pub fn sample_public_key() -> PublicKey {
    PublicKey::from_der(
        STANDARD
            .decode("MCowBQYDK2VwAyEATuGZEKNJq3JwuB09C9pmFoUrpl4f6DsdngAICBbvV/4=")
            .unwrap(),
    )
    .unwrap()
}

pub fn create_client_list(clients: &[(&str, &[u8])]) -> ClientList {
    ClientList::parse(
        &clients
            .iter()
            .map(|(label, key)| {
                format!(
                    r#"
                    [clients.{label}]
                    public_key = """{}"""
                    account = {{ broker = "stub", id = "{LIVE_ACCOUNT}" }}
                    "#,
                    encode_public_key(key),
                )
            })
            .collect::<String>(),
        &StubExternalBrokerClient::new(Default::default(), Default::default(), vec![]),
    )
    .unwrap()
}

pub fn create_authenticator() -> Authenticator {
    create_authenticator_with_key(&ED25519_KEY)
}

pub fn create_authenticator_with_key(key: &[u8]) -> Authenticator {
    Authenticator::new(
        create_client_list(&[("foo", key)]).into(),
        Arc::new(ClockTimer::new()),
    )
}

pub async fn create_token(key: &[u8], time: Timestamp) -> String {
    sign_token(&LocalSigner::from_pem(key).unwrap(), time)
        .await
        .unwrap()
}

pub fn create_headers(authorization: &str) -> HeaderMap {
    [(AUTHORIZATION, HeaderValue::from_str(authorization).unwrap())]
        .into_iter()
        .collect()
}

pub fn issue_time() -> Timestamp {
    "2026-01-01T00:00:00Z".parse().unwrap()
}

pub fn sample_time() -> Timestamp {
    "2025-01-15T16:00:00Z".parse().unwrap()
}

pub fn next_minute() -> Timestamp {
    Timestamp::from_second((Timestamp::now().as_second() / 60 + 1) * 60).unwrap()
}

pub fn trade(time: Timestamp) -> TickSet {
    TickSet::new(
        vec![Tick::new(TickType::Last, Decimal::new(100, 0), time)],
        vec![Tick::new(TickType::Last, 1, time)],
    )
}

pub fn sample_contract_id() -> proto::ContractId {
    proto::ContractId { value: 1 }
}

pub fn sample_contract() -> Contract {
    create_contract_with_rule(&sample_contract_rule())
}

pub fn create_contract_with_rule(rule: &ContractRule) -> Contract {
    Contract::new(
        ContractId::new(1),
        SAMPLE_SYMBOL.into(),
        Currency::Usd,
        SAMPLE_EXCHANGE.into(),
        rule.price_increments().into(),
        rule.lot_size(),
    )
}

pub fn sample_contract_rule() -> ContractRule {
    ContractRule::new(
        vec![
            PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 4)),
            PriceIncrement::new(Decimal::ONE, Decimal::new(1, 2)),
        ],
        Some(Decimal::new(100, 0)),
    )
}

pub fn sample_order_value() -> OrderValue {
    OrderValue::new(
        ContractId::new(1),
        OrderSide::Buy,
        OrderType::Market,
        Decimal::new(10, 0),
        TimeInForce::Day,
    )
}

pub fn sample_fulfillment() -> OrderFulfillment {
    OrderFulfillment::new(
        Decimal::new(15000, 2),
        Decimal::new(10, 0),
        Decimal::new(125, 2),
        Currency::Usd,
    )
}

pub fn sample_fill_events() -> [OrderEventValue; 2] {
    let fulfillment = sample_fulfillment();

    [
        OrderEventValue::Execution(Execution::new(
            "execution-1".into(),
            0,
            fulfillment.price(),
            fulfillment.quantity(),
            sample_time(),
        )),
        OrderEventValue::Commission(ExecutionCommission::new(
            "execution-1".into(),
            0,
            Money::new(fulfillment.commission(), fulfillment.commission_currency()),
        )),
    ]
}

pub fn sample_cancellation() -> OrderEventValue {
    OrderEventValue::Cancellation {
        reason: "cancelled".into(),
    }
}

pub fn sample_rejection() -> OrderEventValue {
    OrderEventValue::Rejection {
        reason: "rejected".into(),
    }
}

pub fn execution(id: &str, revision: u32, quantity: i64) -> OrderEventValue {
    OrderEventValue::Execution(Execution::new(
        id.into(),
        revision,
        Decimal::new(150, 0),
        Decimal::new(quantity, 0),
        sample_time(),
    ))
}

pub fn commission(execution_id: &str, revision: u32, currency: Currency) -> OrderEventValue {
    OrderEventValue::Commission(ExecutionCommission::new(
        execution_id.into(),
        revision,
        Money::new(Decimal::new(125, 2), currency),
    ))
}

pub fn sample_trading_day() -> TradingDay {
    TradingDay::new(
        date(2025, 1, 15),
        vec![TradingSession::new(
            "2025-01-15T09:00:00Z".parse().unwrap(),
            "2025-01-16T01:00:00Z".parse().unwrap(),
        )],
        vec![TradingSession::new(
            "2025-01-15T14:30:00Z".parse().unwrap(),
            "2025-01-15T21:00:00Z".parse().unwrap(),
        )],
    )
}

pub fn meter_provider() -> (SdkMeterProvider, InMemoryMetricExporter) {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter.clone()).build())
        .build();

    (provider, exporter)
}

fn find_metric<T>(
    exporter: &InMemoryMetricExporter,
    name: &str,
    extract: impl Fn(&AggregatedMetrics) -> Option<T>,
) -> Option<T> {
    exporter
        .get_finished_metrics()
        .unwrap()
        .iter()
        .flat_map(|resource| resource.scope_metrics())
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == name)
        .and_then(|metric| extract(metric.data()))
}

fn find_sum<T: Copy>(sum: &Sum<T>, attributes: &[KeyValue]) -> Option<T> {
    sum.data_points()
        .find(|point| {
            attributes
                .iter()
                .all(|attribute| point.attributes().any(|other| other == attribute))
        })
        .map(|point| point.value())
}

pub fn counter_value(
    exporter: &InMemoryMetricExporter,
    name: &str,
    attributes: &[KeyValue],
) -> Option<u64> {
    find_metric(exporter, name, |data| match data {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => find_sum(sum, attributes),
        _ => None,
    })
}

pub fn f64_counter_value(
    exporter: &InMemoryMetricExporter,
    name: &str,
    attributes: &[KeyValue],
) -> Option<f64> {
    find_metric(exporter, name, |data| match data {
        AggregatedMetrics::F64(MetricData::Sum(sum)) => find_sum(sum, attributes),
        _ => None,
    })
}

pub fn histogram_count(exporter: &InMemoryMetricExporter, name: &str) -> Option<u64> {
    find_metric(exporter, name, |data| match data {
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
            Some(histogram.data_points().map(|point| point.count()).sum())
        }
        _ => None,
    })
}

type Hook = Mutex<Option<BoxFuture<'static, Result<(), StoreError>>>>;

/// A trade store that runs hooks around its calls.
pub struct HookedTradeStore {
    store: TursoTradeStore,
    pub before_insertion: Hook,
    pub after_insertion: Hook,
    pub after_ledger_read: Hook,
    pub after_ledgers_read: Hook,
    pub after_event_read: Hook,
    pub after_sequence_read: Hook,
    pub event_reads: Mutex<Vec<(u64, usize)>>,
}

impl HookedTradeStore {
    pub fn new(store: TursoTradeStore) -> Self {
        Self {
            store,
            before_insertion: Default::default(),
            after_insertion: Default::default(),
            after_ledger_read: Default::default(),
            after_ledgers_read: Default::default(),
            after_event_read: Default::default(),
            after_sequence_read: Default::default(),
            event_reads: Default::default(),
        }
    }
}

#[async_trait]
impl TradeStore for HookedTradeStore {
    async fn orders(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<Order>, StoreError> {
        self.store.orders(from, to, account).await
    }

    async fn create_order(
        &self,
        order: &OrderValue,
        rationale: &str,
        account: AccountId,
    ) -> Result<Order, StoreError> {
        self.store.create_order(order, rationale, account).await
    }

    async fn create_order_event(
        &self,
        order_id: Uuid,
        event: &OrderEventValue,
    ) -> Result<OrderEvent, StoreError> {
        run_hook(&self.before_insertion).await?;

        let event = self.store.create_order_event(order_id, event).await?;

        run_hook(&self.after_insertion).await?;

        Ok(event)
    }

    async fn order_ledger(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Vec<OrderEvent>)>, StoreError> {
        let ledger = self.store.order_ledger(order_id, account).await?;

        run_hook(&self.after_ledger_read).await?;

        Ok(ledger)
    }

    async fn order_ledgers(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Vec<OrderEvent>)>, StoreError> {
        let ledgers = self.store.order_ledgers(from, to, account).await?;

        run_hook(&self.after_ledgers_read).await?;

        Ok(ledgers)
    }

    async fn order_events_after(
        &self,
        sequence: u64,
        account: AccountId,
        limit: usize,
    ) -> Result<Vec<OrderEvent>, StoreError> {
        self.event_reads.lock().await.push((sequence, limit));

        let events = self
            .store
            .order_events_after(sequence, account, limit)
            .await?;

        run_hook(&self.after_event_read).await?;

        Ok(events)
    }

    async fn latest_order_event_sequence(&self) -> Result<Option<u64>, StoreError> {
        let sequence = self.store.latest_order_event_sequence().await?;

        run_hook(&self.after_sequence_read).await?;

        Ok(sequence)
    }
}

async fn run_hook(hook: &Hook) -> Result<(), StoreError> {
    if let Some(hook) = hook.lock().await.take() {
        hook.await?;
    }

    Ok(())
}

pub async fn create_order(store: &HookedTradeStore, account: AccountId) -> Order {
    store
        .create_order(&sample_order_value(), "creating an order", account)
        .await
        .unwrap()
}

pub async fn create_order_ledger(database: &turso::Database) -> Arc<OrderLedger> {
    OrderLedger::new(Arc::new(TursoTradeStore::new(
        database.clone(),
        Arc::new(ClockTimer::new()),
    )))
    .await
    .unwrap()
    .into()
}

pub async fn stored_values(store: &impl TradeStore, order_id: Uuid) -> Vec<OrderEventValue> {
    store
        .order_ledger(order_id, LIVE_ACCOUNT)
        .await
        .unwrap()
        .unwrap()
        .1
        .iter()
        .map(|event| event.value().clone())
        .collect()
}

async fn create_database() -> turso::Database {
    let database = turso::Builder::new_local(":memory:")
        .experimental_custom_types(true)
        .build()
        .await
        .unwrap();

    run_turso_migrations(&database).await.unwrap();

    database
}

/// Creates a broker and related types.
pub async fn create_broker(
    client: Arc<StubExternalBrokerClient>,
) -> (
    Broker,
    ContractNewsProvider,
    MarketDataProvider,
    MarketDepthProvider,
    Arc<OrderLedger>,
) {
    let database = create_database().await;

    TursoContractStore::new(database.clone())
        .create(&ContractValue::new(
            SAMPLE_SYMBOL.into(),
            Currency::Usd,
            SAMPLE_EXCHANGE.into(),
        ))
        .await
        .unwrap();

    let timer = Arc::new(ClockTimer::new());
    let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
    let order_ledger = Arc::new(OrderLedger::new(trade_store.clone()).await.unwrap());
    let contract_store = Arc::new(TursoContractStore::new(database.clone()));
    let news_store = Arc::new(TursoNewsStore::new(database.clone(), timer.clone()));
    let subscription_store = Arc::new(TursoSubscriptionStore::new(database.clone()));
    let transient_job_processor = Arc::new(TransientJobProcessor::new());

    (
        Broker::new(
            client.clone(),
            contract_store.clone(),
            Arc::new(TursoExternalOrderStore::new(
                database.clone(),
                timer.clone(),
            )),
            trade_store,
            news_store.clone(),
            order_ledger.clone(),
            &opentelemetry::global::meter("piccat"),
        ),
        ContractNewsProvider::new(
            client.clone(),
            contract_store.clone(),
            news_store,
            subscription_store.clone(),
            None,
            transient_job_processor.clone(),
            timer.clone(),
        ),
        MarketDataProvider::new(
            client.clone(),
            contract_store.clone(),
            Arc::new(TursoPriceTickStore::new(database.clone())),
            Arc::new(TursoSizeTickStore::new(database.clone())),
            Arc::new(TursoBarStore::new(database.clone())),
            BarCalculator::new(
                Arc::new(TursoBarStore::new(database.clone())),
                &opentelemetry::global::meter("piccat"),
            )
            .into(),
            subscription_store.clone(),
            None,
            transient_job_processor.clone(),
            timer.clone(),
            &opentelemetry::global::meter("piccat"),
        ),
        MarketDepthProvider::new(
            client,
            contract_store,
            subscription_store,
            None,
            transient_job_processor,
            timer,
        ),
        order_ledger,
    )
}

/// Fills an order with the sample fulfillment.
pub async fn fill_order(order_ledger: &OrderLedger, order_id: Uuid, account: AccountId) {
    for event in sample_fill_events() {
        order_ledger.append(order_id, account, event).await.unwrap();
    }
}

pub async fn create_service(
    client: Arc<StubExternalBrokerClient>,
) -> (BrokerService, Arc<StubExternalBrokerClient>) {
    let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
        create_broker(client.clone()).await;

    (
        BrokerService::new(
            broker,
            contract_news_provider,
            market_data_provider,
            market_depth_provider,
            pending(),
        ),
        client,
    )
}

pub async fn create_default_service() -> BrokerService {
    create_service(
        StubExternalBrokerClient::new(Default::default(), Default::default(), vec![]).into(),
    )
    .await
    .0
}
