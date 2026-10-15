use crate::{
    BarCalculator, Broker, BrokerService, ContractNewsProvider, MarketDataProvider,
    MarketDepthProvider, TursoBarStore, TursoContractStore, TursoExternalOrderStore,
    TursoNewsStore, TursoPriceTickStore, TursoSizeTickStore, TursoSubscriptionStore,
    TursoTradeStore, contract_store::ContractStore,
    external_broker_client::StubExternalBrokerClient, proto, run_turso_migrations,
};
use alloc::sync::Arc;
use chrono::{DateTime, Utc};
use mafty::{
    ClockTimer, ContractId, ContractValue, Currency, OrderSide, OrderType, OrderValue, TimeInForce,
    TransientJobProcessor,
};
use rust_decimal::Decimal;
use uuid::Uuid;

pub const SAMPLE_SYMBOL: &str = "AAPL";
pub const SAMPLE_EXCHANGE: &str = "SMART";
pub const LIVE_ACCOUNT: Uuid = Uuid::from_u128(1);
pub const PAPER_ACCOUNT: Uuid = Uuid::from_u128(2);

pub fn sample_time() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

pub fn sample_contract_id() -> proto::ContractId {
    proto::ContractId { value: 1 }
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
            &opentelemetry::global::meter("gigi"),
        ),
        ContractNewsProvider::new(
            client.clone(),
            contract_store.clone(),
            news_store,
            subscription_store.clone(),
            transient_job_processor.clone(),
            timer.clone(),
        ),
        MarketDataProvider::new(
            client.clone(),
            contract_store.clone(),
            Arc::new(TursoPriceTickStore::new(database.clone())),
            Arc::new(TursoSizeTickStore::new(database.clone())),
            Arc::new(TursoBarStore::new(database.clone())),
            Arc::new(BarCalculator::new(Arc::new(TursoBarStore::new(
                database.clone(),
            )))),
            subscription_store.clone(),
            transient_job_processor.clone(),
            timer.clone(),
        ),
        MarketDepthProvider::new(
            client,
            contract_store,
            subscription_store,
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
        ),
        client,
    )
}

pub async fn create_default_service() -> BrokerService {
    create_service(Arc::new(StubExternalBrokerClient::new(
        Default::default(),
        Default::default(),
        vec![],
    )))
    .await
    .0
}
