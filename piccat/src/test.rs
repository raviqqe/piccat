use crate::{
    AccountId, BarCalculator, Broker, Client, ClientId, ClientList, ContractNewsProvider,
    MarketDataProvider, MarketDepthProvider, OrderOutcomeNotifier, TursoBarStore,
    TursoContractStore, TursoExternalOrderStore, TursoNewsStore, TursoPriceTickStore,
    TursoSizeTickStore, TursoSubscriptionStore, TursoTradeStore,
    contract_store::ContractStore,
    external_broker_client::{ContractRule, StubExternalBrokerClient},
    grpc::{Authenticator, BrokerService, client_token::sign_token, proto},
    run_turso_migrations,
};
use alloc::sync::Arc;
use base64::{Engine, engine::general_purpose::STANDARD};
use core::future::pending;
use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use jiff::{Timestamp, civil::date};
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};
use piccat_core::{
    ClockTimer, Contract, ContractId, ContractValue, Currency, LocalSigner, OrderFulfillment,
    OrderSide, OrderType, OrderValue, PriceIncrement, PublicKey, Tick, TickSet, TickType,
    TimeInForce, TradingDay, TradingSession, TransientJobProcessor,
    test::{ED25519_KEY, encode_public_key},
};
use rust_decimal::Decimal;
use std::sync::LazyLock;

// The client IDs are equal to digests of the sample and other public keys by OpenSSL, but in the
// URL-safe alphabet without padding:
//
// ```sh
// openssl dgst -sha256 -binary <public key in DER> | openssl base64
// ```
pub const SAMPLE_CLIENT_ID: &str = "ni:///sha-256;rqUpCViYxz_FjWcsThC-qUozQJ7ne5xL9UPPL7Actt8";
pub const OTHER_CLIENT_ID: &str = "ni:///sha-256;7QDjhCLg36TDMRxXTmFBoCDRk1EmlcsuHV7oT-AskeE";
pub const SAMPLE_SYMBOL: &str = "AAPL";
pub const SAMPLE_EXCHANGE: &str = "SMART";
pub const LIVE_ACCOUNT: AccountId = AccountId::new(1);
pub const PAPER_ACCOUNT: AccountId = AccountId::new(2);
pub static CLIENT: LazyLock<ClientId> = LazyLock::new(|| SAMPLE_CLIENT_ID.parse().unwrap());
pub static OTHER_CLIENT: LazyLock<ClientId> = LazyLock::new(|| OTHER_CLIENT_ID.parse().unwrap());

pub fn client_for_account(account: AccountId) -> Arc<Client> {
    Client::new(sample_public_key(), "foo".into(), account).into()
}

pub fn sample_public_key() -> PublicKey {
    PublicKey::from_der(
        STANDARD
            .decode("MCowBQYDK2VwAyEATuGZEKNJq3JwuB09C9pmFoUrpl4f6DsdngAICBbvV/4=")
            .unwrap(),
    )
    .unwrap()
}

pub fn other_public_key() -> PublicKey {
    PublicKey::from_der(
        STANDARD
            .decode("MCowBQYDK2VwAyEAvccGWNmWZSMGNhdpm/VdF8GBnMnvtjuBAvzwMjZuslU=")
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

pub fn counter_value(
    exporter: &InMemoryMetricExporter,
    name: &str,
    attributes: &[KeyValue],
) -> Option<u64> {
    find_metric(exporter, name, |data| match data {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
            .data_points()
            .find(|point| {
                attributes
                    .iter()
                    .all(|attribute| point.attributes().any(|other| other == attribute))
            })
            .map(|point| point.value()),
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
    Arc<TursoTradeStore>,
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
            trade_store.clone(),
            news_store.clone(),
            OrderOutcomeNotifier::new().into(),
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
        trade_store,
    )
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
