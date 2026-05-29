use crate::{
    BrokerService, LocalBroker, TursoBarStore, TursoContractStore, TursoExternalOrderStore,
    TursoNewsStore, TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError, ExternalOrder},
    proto, run_turso_migrations,
};
use alloc::{collections::BTreeMap, sync::Arc};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::{
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering},
};
use futures::{Stream, stream};
use mafty::{
    BrokerKind, ClockTimer, Contract, ContractId, ContractValue, Currency, MarketDepthUpdate,
    NewsArticle, Order, OrderAnalysis, OrderFulfillment, OrderSide, OrderType, OrderValue,
    Position, TickSet, TimeInForce, TransientJobProcessor,
};
use rust_decimal::Decimal;
use serde_json::Value as JsonValue;
use std::sync::Mutex;

pub const SAMPLE_SYMBOL: &str = "AAPL";
pub const SAMPLE_EXCHANGE: &str = "SMART";

pub type OrderResultEntry = (String, Result<OrderFulfillment, String>);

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

pub struct StubExternalBrokerClient {
    cash: Vec<(Currency, Decimal)>,
    positions: Vec<(String, Currency, String, Decimal, Decimal)>,
    order_results: Mutex<Vec<OrderResultEntry>>,
    analysis: Mutex<Option<OrderAnalysis>>,
    submitted: AtomicUsize,
    cancelled: Mutex<Vec<String>>,
}

impl StubExternalBrokerClient {
    pub fn new() -> Self {
        Self {
            cash: vec![],
            positions: vec![],
            order_results: Mutex::new(vec![]),
            analysis: Mutex::new(None),
            submitted: AtomicUsize::new(0),
            cancelled: Mutex::new(vec![]),
        }
    }

    pub fn with_cash(mut self, currency: Currency, amount: Decimal) -> Self {
        self.cash.push((currency, amount));
        self
    }

    pub fn with_position(
        mut self,
        symbol: &str,
        currency: Currency,
        exchange: &str,
        quantity: Decimal,
        average_cost: Decimal,
    ) -> Self {
        self.positions.push((
            symbol.into(),
            currency,
            exchange.into(),
            quantity,
            average_cost,
        ));
        self
    }

    pub fn with_analysis(self, analysis: OrderAnalysis) -> Self {
        *self.analysis.lock().unwrap() = Some(analysis);
        self
    }

    pub fn cancelled_ids(&self) -> Vec<String> {
        self.cancelled.lock().unwrap().clone()
    }

    pub fn submitted_count(&self) -> usize {
        self.submitted.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl ExternalBrokerClient for StubExternalBrokerClient {
    fn paper(&self) -> bool {
        true
    }

    async fn contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, ExternalBrokerClientError> {
        Ok(vec![ContractValue::new(
            symbol.into(),
            currency,
            exchange.unwrap_or(SAMPLE_EXCHANGE).into(),
        )])
    }

    async fn cash(&self) -> Result<BTreeMap<Currency, Decimal>, ExternalBrokerClientError> {
        Ok(self.cash.iter().copied().collect())
    }

    async fn positions(
        &self,
    ) -> Result<BTreeMap<ContractValue, Position>, ExternalBrokerClientError> {
        Ok(self
            .positions
            .iter()
            .map(|(symbol, currency, exchange, quantity, average_cost)| {
                (
                    ContractValue::new(symbol.clone(), *currency, exchange.clone()),
                    Position::new(*quantity, *average_cost),
                )
            })
            .collect())
    }

    async fn subscribe_market_data(
        &self,
        _contract: &Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<TickSet, ExternalBrokerClientError>> + Send>>,
        ExternalBrokerClientError,
    > {
        Ok(Box::pin(stream::pending()))
    }

    async fn subscribe_market_depth(
        &self,
        _contract: &Contract,
        _levels: usize,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<MarketDepthUpdate, ExternalBrokerClientError>> + Send>>,
        ExternalBrokerClientError,
    > {
        Ok(Box::pin(stream::pending()))
    }

    async fn subscribe_news(
        &self,
    ) -> Result<
        Option<Pin<Box<dyn Stream<Item = Result<NewsArticle, ExternalBrokerClientError>> + Send>>>,
        ExternalBrokerClientError,
    > {
        Ok(None)
    }

    async fn subscribe_contract_news(
        &self,
        _contract: &Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<NewsArticle, ExternalBrokerClientError>> + Send>>,
        ExternalBrokerClientError,
    > {
        Ok(Box::pin(stream::pending()))
    }

    async fn submit_order(
        &self,
        _order: &Order,
        _contract: &Contract,
    ) -> Result<ExternalOrder, ExternalBrokerClientError> {
        let index = self.submitted.fetch_add(1, Ordering::Relaxed) + 1;

        Ok(ExternalOrder::new(
            format!("ext-{index}"),
            BrokerKind::InteractiveBrokers,
            JsonValue::Null,
        ))
    }

    async fn order_results(
        &self,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<OrderResultEntry, ExternalBrokerClientError>> + Send>>,
        ExternalBrokerClientError,
    > {
        Ok(Box::pin(stream::iter(
            core::mem::take(&mut *self.order_results.lock().unwrap())
                .into_iter()
                .map(Ok),
        )))
    }

    async fn cancel_order(&self, external_id: &str) -> Result<(), ExternalBrokerClientError> {
        self.cancelled.lock().unwrap().push(external_id.into());

        Ok(())
    }

    async fn analyze_order(
        &self,
        _order: &OrderValue,
        contract: &Contract,
    ) -> Result<OrderAnalysis, ExternalBrokerClientError> {
        Ok(self
            .analysis
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| OrderAnalysis::new(Decimal::ZERO, contract.currency())))
    }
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

/// Creates a broker backed by in-memory stores and a seeded sample contract.
pub async fn create_broker(
    client: Arc<StubExternalBrokerClient>,
) -> (Arc<LocalBroker>, Arc<TursoTradeStore>) {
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

    (
        Arc::new(
            LocalBroker::try_new(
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
            .unwrap(),
        ),
        trade_store,
    )
}

pub async fn create_service(
    client: Arc<StubExternalBrokerClient>,
) -> (BrokerService, Arc<StubExternalBrokerClient>) {
    (
        BrokerService::new(create_broker(client.clone()).await.0),
        client,
    )
}

pub async fn create_default_service() -> BrokerService {
    create_service(Arc::new(StubExternalBrokerClient::new()))
        .await
        .0
}
