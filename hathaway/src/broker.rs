//! A broker.

mod error;

pub use self::error::BrokerError;
use crate::{
    Contract, ContractId, ContractValue, Currency, MarketData, Order, OrderFulfillment, Portfolio,
    Tick, TickType, TickValue, broker_client::BrokerClient, contract_store::ContractStore,
    job_processor::JobProcessor, price_tick_store::PriceTickStore, size_tick_store::SizeTickStore,
};
use alloc::{collections::BTreeSet, sync::Arc};
use chrono::{DateTime, Utc};
use futures::{StreamExt, future::try_join_all};
use std::collections::HashMap;
use tokio::{sync::Mutex, try_join};
use tracing::{info, warn};

/// A broker.
#[derive(Clone)]
pub struct Broker {
    client: Arc<dyn BrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
    size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
    job_processor: Arc<JobProcessor>,
    contract_subscriptions: Arc<Mutex<HashMap<ContractId, DateTime<Utc>>>>,
}

impl Broker {
    /// Creates a broker.
    pub fn new(
        client: Arc<dyn BrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
        size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
        job_processor: Arc<JobProcessor>,
    ) -> Self {
        Self {
            client,
            contract_store,
            price_tick_store,
            size_tick_store,
            job_processor,
            contract_subscriptions: Default::default(),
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
        self.contract_subscriptions
            .lock()
            .await
            .contains_key(&contract_id)
    }

    /// Returns subscribed contracts.
    pub async fn subscribed_contracts(&self) -> Result<Vec<Contract>, BrokerError> {
        Ok(self
            .contract_store
            .list(
                &self
                    .contract_subscriptions
                    .lock()
                    .await
                    .keys()
                    .copied()
                    .collect::<Vec<_>>(),
            )
            .await?)
    }

    /// Subscribes to market data for given contracts.
    // TODO Return a stream.
    pub async fn subscribe_contracts(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<(), BrokerError> {
        for &contract_id in contract_ids {
            let mut subscriptions = self.contract_subscriptions.lock().await;

            if subscriptions.contains_key(&contract_id) {
                continue;
            }

            let contract = self.contract_store.get(contract_id).await?;
            let mut stream = self.client.subscribe_market_data(&contract).await?;
            let price_tick_store = self.price_tick_store.clone();
            let size_tick_store = self.size_tick_store.clone();
            let symbol = contract.symbol().to_owned();

            self.job_processor.spawn(async move {
                while let Some(result) = stream.next().await {
                    let tick = match result {
                        Ok(tick) => tick,
                        Err(error) => {
                            warn!(
                                %error,
                                symbol = symbol.as_str(),
                                "market data tick error",
                            );
                            continue;
                        }
                    };

                    let result = match tick.value() {
                        TickValue::Price(_) => price_tick_store.create(contract_id, &tick).await,
                        TickValue::Size(_) => size_tick_store.create(contract_id, &tick).await,
                    };

                    if let Err(error) = result {
                        warn!(
                            %error,
                            symbol = symbol.as_str(),
                            "failed to persist tick",
                        );
                    }
                }

                info!(symbol = symbol.as_str(), "market data subscription ended");
            })?;

            subscriptions.insert(contract_id, Utc::now());
        }

        Ok(())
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
            .contract_subscriptions
            .lock()
            .await
            .get(&contract_id)
            .copied()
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
                        .chain(&size_ticks)
                        .map(Tick::time)
                        .max()
                        .ok_or(BrokerError::NoTickFound(contract_id))?,
                ),
                apply_price_tick,
            ),
            apply_size_tick,
        ))
    }

    /// Submits an order.
    pub async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerError> {
        Ok(self
            .client
            .submit_order(order, &self.contract_store.get(order.contract_id()).await?)
            .await?)
    }
}

fn apply_price_tick(data: MarketData, tick: &Tick) -> MarketData {
    let value = Some(tick.value().decimal());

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
        _ => {
            warn!(r#type = %tick.r#type(), "skipped price tick");
            data
        }
    }
}

fn apply_size_tick(data: MarketData, tick: &Tick) -> MarketData {
    let value = tick
        .value()
        .decimal()
        .try_into()
        .ok()
        .filter(|&value: &u64| value > 0);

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
        ContractValue, Currency, OrderSide, OrderType, Position, TursoContractStore,
        TursoPriceTickStore, TursoSizeTickStore, broker_client::StubBrokerClient,
        job_processor::JobProcessor, store::turso::create_test_database,
    };
    use alloc::collections::BTreeMap;
    use chrono::DateTime;
    use rust_decimal::Decimal;
    use tokio::task::yield_now;
    use turso::Database;
    use uuid::Uuid;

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

    fn sample_price_ticks(time: DateTime<Utc>) -> Vec<Tick> {
        vec![
            Tick::new(
                TickType::Open,
                TickValue::Price(Decimal::new(14900, 2)),
                time,
            ),
            Tick::new(
                TickType::High,
                TickValue::Price(Decimal::new(15200, 2)),
                time,
            ),
            Tick::new(
                TickType::Low,
                TickValue::Price(Decimal::new(14850, 2)),
                time,
            ),
            Tick::new(
                TickType::Close,
                TickValue::Price(Decimal::new(15100, 2)),
                time,
            ),
        ]
    }

    fn sample_size_ticks(time: DateTime<Utc>) -> Vec<Tick> {
        vec![
            Tick::new(
                TickType::Volume,
                TickValue::Size(Decimal::new(1_000_000, 0)),
                time,
            ),
            Tick::new(TickType::Last, TickValue::Size(Decimal::new(100, 0)), time),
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
    ) {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(StubBrokerClient::new(
            sample_cash(),
            sample_positions(),
            vec![],
        ));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        (
            Broker::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database)),
                price_tick_store.clone(),
                size_tick_store.clone(),
                Arc::new(JobProcessor::new()),
            ),
            client,
            price_tick_store,
            size_tick_store,
        )
    }

    async fn populate_ticks(
        price_tick_store: &TursoPriceTickStore,
        size_tick_store: &TursoSizeTickStore,
        time: DateTime<Utc>,
    ) {
        for tick in sample_price_ticks(time) {
            price_tick_store
                .create(sample_contract().id(), &tick)
                .await
                .unwrap();
        }

        for tick in sample_size_ticks(time) {
            size_tick_store
                .create(sample_contract().id(), &tick)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn read_market_data_since_subscription_started() {
        let (broker, _, price_tick_store, size_tick_store) = create_broker().await;

        broker
            .subscribe_contracts(&[sample_contract().id()].into())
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
    async fn fail_market_data_for_ticks_before_subscription_started() {
        let (broker, _, price_tick_store, size_tick_store) = create_broker().await;

        populate_ticks(&price_tick_store, &size_tick_store, sample_time()).await;
        broker
            .subscribe_contracts(&[sample_contract().id()].into())
            .await
            .unwrap();

        assert_eq!(
            broker.market_data(sample_contract().id()).await,
            Err(BrokerError::NoTickFound(sample_contract().id())),
        );
    }

    #[tokio::test]
    async fn delegate_submit_order() {
        let (broker, client, ..) = create_broker().await;

        broker
            .submit_order(&Order::restore(
                Uuid::now_v7(),
                sample_contract().id(),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(5, 0),
                false,
                Utc::now(),
            ))
            .await
            .unwrap();

        assert_eq!(client.submitted_orders().await.len(), 1);
    }

    #[tokio::test]
    async fn subscribe_persists_ticks() {
        let database = create_database_with_sample_contract().await;
        let price_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        let ticks = vec![
            Tick::new(
                TickType::Close,
                TickValue::Price(Decimal::new(15100, 2)),
                sample_time(),
            ),
            Tick::new(
                TickType::Volume,
                TickValue::Size(Decimal::new(500_000, 0)),
                sample_time(),
            ),
        ];

        let broker = Broker::new(
            Arc::new(StubBrokerClient::new(
                sample_cash(),
                sample_positions(),
                ticks,
            )),
            Arc::new(TursoContractStore::new(database)),
            price_store.clone(),
            size_store.clone(),
            Arc::new(JobProcessor::new()),
        );

        broker
            .subscribe_contracts(&[sample_contract().id()].into())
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
            Arc::new(TursoSizeTickStore::new(database)),
            Arc::new(JobProcessor::new()),
        );

        let ids = [sample_contract().id()].into();

        broker.subscribe_contracts(&ids).await.unwrap();
        broker.subscribe_contracts(&ids).await.unwrap();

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
                .subscribe_contracts(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(broker.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (broker, ..) = create_broker().await;

            broker
                .subscribe_contracts(&[sample_contract().id()].into())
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
                .subscribe_contracts(&[sample_contract().id()].into())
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
                Arc::new(TursoSizeTickStore::new(database)),
                Arc::new(JobProcessor::new()),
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
                Arc::new(TursoSizeTickStore::new(database)),
                Arc::new(JobProcessor::new()),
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
