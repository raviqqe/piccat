//! A market data provider.

mod error;
mod subscription;

pub use self::error::MarketDataError;
use self::subscription::MarketDataSubscription;
use crate::{
    bar_calculator::BarCalculator,
    bar_store::BarStore,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    price_tick_store::PriceTickStore,
    size_tick_store::SizeTickStore,
    subscription::{Subscription, SubscriptionKind},
    subscription_store::SubscriptionStore,
};
use alloc::{collections::BTreeSet, sync::Arc};
use chrono::{DateTime, Utc};
use core::time::Duration;
use futures::StreamExt;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use pickat_core::{
    Bar, Contract, ContractId, MarketData, MarketDataHistory, Tick, TickSet, TickType, Timer,
    TransientJobProcessor,
};
use rust_decimal::Decimal;
use scc::{HashMap, hash_map::Entry};
use std::time::Instant;
use tokio::{spawn, sync::Semaphore, try_join};
use tracing::warn;

const SUBSCRIPTION_STREAM_ENDED_MESSAGE: &str = "subscription stream ended";

#[derive(Clone)]
struct Metrics {
    ticks: Counter<u64>,
    duration: Histogram<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            ticks: meter
                .u64_counter("ticks")
                .with_description("Number of processed ticks.")
                .build(),
            duration: meter
                .f64_histogram("tick.processing.duration")
                .with_unit("s")
                .with_description("Duration of tick processing.")
                .build(),
        }
    }

    fn record(&self, ticks: &TickSet, elapsed: Duration) {
        for (kind, r#type) in ticks
            .prices()
            .iter()
            .map(|tick| ("price", tick.r#type()))
            .chain(ticks.sizes().iter().map(|tick| ("size", tick.r#type())))
        {
            self.ticks.add(
                1,
                &[
                    KeyValue::new("kind", kind),
                    KeyValue::new("type", r#type.to_string()),
                ],
            );
        }

        self.duration.record(elapsed.as_secs_f64(), &[]);
    }
}

/// A market data provider.
pub struct MarketDataProvider {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
    size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
    bar_store: Arc<dyn BarStore + Send + Sync>,
    bar_calculator: Arc<BarCalculator>,
    subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
    subscription_limit: usize,
    subscription_permits: Arc<Semaphore>,
    transient_job_processor: Arc<TransientJobProcessor>,
    timer: Arc<dyn Timer + Send + Sync>,
    metrics: Metrics,
    subscriptions: Arc<HashMap<ContractId, MarketDataSubscription>>,
}

impl MarketDataProvider {
    /// Creates a market data provider.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
        size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
        bar_store: Arc<dyn BarStore + Send + Sync>,
        bar_calculator: Arc<BarCalculator>,
        subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
        subscription_limit: Option<usize>,
        transient_job_processor: Arc<TransientJobProcessor>,
        timer: Arc<dyn Timer + Send + Sync>,
        meter: &Meter,
    ) -> Self {
        let subscription_limit = subscription_limit
            .unwrap_or(usize::MAX)
            .min(Semaphore::MAX_PERMITS);

        Self {
            client,
            contract_store,
            price_tick_store,
            size_tick_store,
            bar_store,
            bar_calculator,
            subscription_store,
            subscription_limit,
            subscription_permits: Arc::new(Semaphore::new(subscription_limit)),
            transient_job_processor,
            timer,
            metrics: Metrics::new(meter),
            subscriptions: Default::default(),
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), MarketDataError> {
        let subscriptions = self
            .subscription_store
            .list(SubscriptionKind::MarketData)
            .await?;

        if subscriptions.len() > self.subscription_limit {
            warn!(
                limit = self.subscription_limit,
                total = subscriptions.len(),
                "deleting market data subscriptions beyond the limit",
            );
        }

        for subscription in subscriptions.iter().take(self.subscription_limit) {
            self.start_subscription(subscription).await?;
        }

        for subscription in subscriptions.iter().skip(self.subscription_limit) {
            self.subscription_store
                .delete(subscription.contract_id(), SubscriptionKind::MarketData)
                .await?;
        }

        Ok(())
    }

    /// Returns whether a contract is subscribed.
    pub async fn is_subscribed(&self, contract_id: ContractId) -> bool {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.error().is_none()
            })
            .await
            .unwrap_or(false)
    }

    /// Returns subscribed contracts.
    pub async fn subscriptions(&self) -> Result<Vec<Contract>, MarketDataError> {
        let mut ids = vec![];

        self.subscriptions
            .iter_async(|id, subscription| {
                if subscription.error().is_none() {
                    ids.push(*id);
                }

                true
            })
            .await;

        Ok(self.contract_store.list(&ids).await?)
    }

    /// Subscribes to updates for given contracts.
    pub async fn subscribe(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<(), MarketDataError> {
        for &contract_id in contract_ids {
            self.start_subscription(&Subscription::new(
                contract_id,
                SubscriptionKind::MarketData,
                self.timer.now().await,
            ))
            .await?;
        }

        Ok(())
    }

    async fn start_subscription(&self, subscription: &Subscription) -> Result<(), MarketDataError> {
        let contract_id = subscription.contract_id();

        self.subscriptions
            .remove_if_async(&contract_id, |subscription| subscription.error().is_some())
            .await;

        let Entry::Vacant(entry) = self.subscriptions.entry_async(contract_id).await else {
            return Ok(());
        };

        let permit = self
            .subscription_permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| MarketDataError::SubscriptionLimitReached(self.subscription_limit))?;
        let contract = self.contract_store.get(contract_id).await?;
        let mut stream = self.client.subscribe_market_data(&contract).await?;

        self.subscription_store.create(subscription).await?;

        let mut occupied = entry.insert_entry(MarketDataSubscription::new(permit));

        let subscriptions = self.subscriptions.clone();
        let price_tick_store = self.price_tick_store.clone();
        let size_tick_store = self.size_tick_store.clone();
        let bar_calculator = self.bar_calculator.clone();
        let metrics = self.metrics.clone();
        let consumer = spawn(async move {
            bar_calculator.reset(contract_id).await;

            let error = loop {
                match stream.next().await {
                    Some(Ok(ticks)) => {
                        let start = Instant::now();
                        price_tick_store.create(contract_id, ticks.prices()).await?;
                        size_tick_store.create(contract_id, ticks.sizes()).await?;
                        metrics.record(&ticks, start.elapsed());
                        bar_calculator.update(contract_id, &ticks).await?;
                    }
                    Some(Err(error)) => break error,
                    None => {
                        break ExternalBrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE);
                    }
                }
            };

            subscriptions
                .update_async(&contract_id, |_, subscription| {
                    subscription.set_error(error);
                })
                .await;

            Ok::<_, MarketDataError>(())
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

    /// Unsubscribes from updates for a contract.
    // TODO Keep subscriptions that other subscribers still use.
    pub async fn unsubscribe(&self, contract_id: ContractId) -> Result<(), MarketDataError> {
        let Entry::Occupied(entry) = self.subscriptions.entry_async(contract_id).await else {
            return Err(MarketDataError::ContractNotSubscribed(contract_id));
        };

        self.subscription_store
            .delete(contract_id, SubscriptionKind::MarketData)
            .await?;
        drop(entry.remove());

        Ok(())
    }

    /// Returns a snapshot for a contract.
    pub async fn data(&self, contract_id: ContractId) -> Result<MarketData, MarketDataError> {
        let since = self
            .subscription(contract_id)
            .await?
            .ok_or(MarketDataError::ContractNotSubscribed(contract_id))?;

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

    /// Returns a history for a contract.
    pub async fn history(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
        price_tick_types: &[TickType],
        size_tick_types: &[TickType],
    ) -> Result<MarketDataHistory, MarketDataError> {
        let since = self
            .subscription(contract_id)
            .await?
            .ok_or(MarketDataError::ContractNotSubscribed(contract_id))?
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

    /// Returns the latest bar for a contract.
    pub async fn latest_bar(
        &self,
        contract_id: ContractId,
        interval: Duration,
    ) -> Result<Option<Bar>, MarketDataError> {
        Ok(self
            .bar_store
            .latest(
                contract_id,
                interval,
                Some(
                    self.subscription(contract_id)
                        .await?
                        .ok_or(MarketDataError::ContractNotSubscribed(contract_id))?,
                ),
            )
            .await?)
    }

    /// Returns bars for a contract.
    pub async fn bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: DateTime<Utc>,
    ) -> Result<Vec<Bar>, MarketDataError> {
        Ok(self
            .bar_store
            .history(
                contract_id,
                interval,
                self.subscription(contract_id)
                    .await?
                    .ok_or(MarketDataError::ContractNotSubscribed(contract_id))?
                    .max(since),
            )
            .await?)
    }

    async fn subscription(
        &self,
        contract_id: ContractId,
    ) -> Result<Option<DateTime<Utc>>, MarketDataError> {
        match self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.error().cloned()
            })
            .await
        {
            None => Ok(None),
            Some(Some(error)) => Err(error.into()),
            Some(None) => Ok(self
                .subscription_store
                .get(contract_id, SubscriptionKind::MarketData)
                .await?
                .map(|subscription| subscription.subscribed_at())),
        }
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
        TursoBarStore, TursoContractStore, TursoPriceTickStore, TursoSizeTickStore,
        TursoSubscriptionStore, external_broker_client::StubExternalBrokerClient,
        store::turso::create_test_database,
    };
    use chrono::SubsecRound;
    use pickat_core::{ClockTimer, ContractValue, Currency};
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

    fn sample_bar(interval: Duration, opened_at: DateTime<Utc>) -> Bar {
        Bar::new(
            interval,
            opened_at,
            Decimal::new(14900, 2),
            Decimal::new(15200, 2),
            Decimal::new(14850, 2),
            Decimal::new(15100, 2),
            1_000,
            10,
        )
    }

    fn stub_client() -> Arc<StubExternalBrokerClient> {
        Arc::new(StubExternalBrokerClient::new(
            Default::default(),
            Default::default(),
            vec![],
        ))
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

    fn create_provider(
        database: &Database,
        client: Arc<StubExternalBrokerClient>,
        transient_job_processor: Arc<TransientJobProcessor>,
    ) -> MarketDataProvider {
        create_provider_with_limit(database, client, transient_job_processor, None)
    }

    fn create_provider_with_limit(
        database: &Database,
        client: Arc<StubExternalBrokerClient>,
        transient_job_processor: Arc<TransientJobProcessor>,
        subscription_limit: Option<usize>,
    ) -> MarketDataProvider {
        MarketDataProvider::new(
            client,
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoPriceTickStore::new(database.clone())),
            Arc::new(TursoSizeTickStore::new(database.clone())),
            Arc::new(TursoBarStore::new(database.clone())),
            Arc::new(BarCalculator::new(
                Arc::new(TursoBarStore::new(database.clone())),
                &opentelemetry::global::meter("pickat"),
            )),
            Arc::new(TursoSubscriptionStore::new(database.clone())),
            subscription_limit,
            transient_job_processor,
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("pickat"),
        )
    }

    async fn create_provider_with_stores() -> (
        MarketDataProvider,
        Arc<StubExternalBrokerClient>,
        Arc<TursoPriceTickStore>,
        Arc<TursoSizeTickStore>,
    ) {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(StubExternalBrokerClient::new(
            Default::default(),
            Default::default(),
            vec![],
        ));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        let provider = MarketDataProvider::new(
            client.clone(),
            Arc::new(TursoContractStore::new(database.clone())),
            price_tick_store.clone(),
            size_tick_store.clone(),
            Arc::new(TursoBarStore::new(database.clone())),
            Arc::new(BarCalculator::new(
                Arc::new(TursoBarStore::new(database.clone())),
                &opentelemetry::global::meter("pickat"),
            )),
            Arc::new(TursoSubscriptionStore::new(database)),
            None,
            Arc::new(TransientJobProcessor::new()),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("pickat"),
        );

        (provider, client, price_tick_store, size_tick_store)
    }

    async fn create_provider_with_tick_sets(
        database: Database,
        tick_sets: Vec<TickSet>,
    ) -> (MarketDataProvider, Arc<TursoBarStore>) {
        let bar_store = Arc::new(TursoBarStore::new(database.clone()));
        let provider = MarketDataProvider::new(
            Arc::new(StubExternalBrokerClient::new(
                Default::default(),
                Default::default(),
                tick_sets,
            )),
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoPriceTickStore::new(database.clone())),
            Arc::new(TursoSizeTickStore::new(database.clone())),
            bar_store.clone(),
            Arc::new(BarCalculator::new(
                bar_store.clone(),
                &opentelemetry::global::meter("pickat"),
            )),
            Arc::new(TursoSubscriptionStore::new(database)),
            None,
            Arc::new(TransientJobProcessor::new()),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("pickat"),
        );
        (provider, bar_store)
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
        let (provider, _, price_tick_store, size_tick_store) = create_provider_with_stores().await;

        provider
            .subscribe(&[sample_contract().id()].into())
            .await
            .unwrap();
        populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

        let data = provider.data(sample_contract().id()).await.unwrap();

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
        let (provider, ..) = create_provider_with_stores().await;

        assert_eq!(
            provider.data(sample_contract().id()).await,
            Err(MarketDataError::ContractNotSubscribed(
                sample_contract().id()
            )),
        );
    }

    #[tokio::test]
    async fn fall_back_to_subscription_time_for_ticks_before_subscription_started() {
        let (provider, _, price_tick_store, size_tick_store) = create_provider_with_stores().await;

        populate_ticks(&price_tick_store, &size_tick_store, sample_time()).await;

        // Subscription times are persisted at whole-second precision on Turso.
        let before = Utc::now().trunc_subsecs(0);
        provider
            .subscribe(&[sample_contract().id()].into())
            .await
            .unwrap();
        let after = Utc::now();

        let data = provider.data(sample_contract().id()).await.unwrap();

        assert_eq!(data.contract_id(), sample_contract().id());
        assert!(data.timestamp() >= before);
        assert!(data.timestamp() <= after);
    }

    mod subscription_error {
        use super::*;
        use tokio::time::timeout;

        async fn create_provider_with_tick_error(
            error: ExternalBrokerClientError,
        ) -> (MarketDataProvider, Arc<TransientJobProcessor>) {
            let database = create_database_with_sample_contract().await;
            let client = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_tick_stream_error(error),
            );
            let transient_job_processor = Arc::new(TransientJobProcessor::new());

            (
                create_provider(&database, client, transient_job_processor.clone()),
                transient_job_processor,
            )
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_data_query() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::Client(ExternalBrokerClientError::new(
                    "stream broken",
                ))),
            );
        }

        #[tokio::test]
        async fn surface_stream_error_on_market_data_history_query() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                provider
                    .history(
                        sample_contract().id(),
                        DateTime::<Utc>::MIN_UTC,
                        &[TickType::Last],
                        &[TickType::Volume],
                    )
                    .await,
                Err(MarketDataError::Client(ExternalBrokerClientError::new(
                    "stream broken",
                ))),
            );
        }

        #[tokio::test]
        async fn keep_returning_stream_error_across_queries() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            for _ in 0..3 {
                assert!(matches!(
                    provider.data(sample_contract().id()).await,
                    Err(MarketDataError::Client(_)),
                ));
            }
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_stream_error() {
            let (provider, transient_job_processor) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::Client(_)),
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
            let provider = create_provider(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .close_streams_after_items(),
                ),
                Arc::new(TransientJobProcessor::new()),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::Client(_)),
            ));

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            provider.data(sample_contract().id()).await.unwrap();
        }

        #[tokio::test]
        async fn persist_ticks_recorded_before_stream_error() {
            let database = create_database_with_sample_contract().await;
            let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
            let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));
            let client = Arc::new(
                StubExternalBrokerClient::new(
                    Default::default(),
                    Default::default(),
                    vec![TickSet::new(
                        sample_price_ticks(sample_time()),
                        sample_size_ticks(sample_time()),
                    )],
                )
                .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken")),
            );
            let provider = MarketDataProvider::new(
                client,
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                size_tick_store.clone(),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(BarCalculator::new(
                    Arc::new(TursoBarStore::new(database.clone())),
                    &opentelemetry::global::meter("pickat"),
                )),
                Arc::new(TursoSubscriptionStore::new(database)),
                None,
                Arc::new(TransientJobProcessor::new()),
                Arc::new(ClockTimer::new()),
                &opentelemetry::global::meter("pickat"),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::Client(_)),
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

        #[tokio::test]
        async fn report_unsubscribed_after_stream_error() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn exclude_errored_subscription_from_list() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions().await.unwrap(), vec![]);
        }

        #[tokio::test]
        async fn list_only_healthy_among_mixed_subscriptions() {
            let database = create_database_with_sample_contract().await;
            let healthy = TursoContractStore::new(database.clone())
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();
            let provider = create_provider(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken")),
                ),
                Arc::new(TransientJobProcessor::new()),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.subscribe(&[healthy.id()].into()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions().await.unwrap(), vec![healthy]);
        }

        #[tokio::test]
        async fn report_subscribed_after_recovery() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id()).await);
        }
    }

    mod history {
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
            let (provider, _, price_tick_store, size_tick_store) =
                create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = provider
                .history(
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
            let (provider, ..) = create_provider_with_stores().await;

            assert_eq!(
                provider
                    .history(
                        sample_contract().id(),
                        DateTime::<Utc>::MIN_UTC,
                        ALL_PRICE_TICK_TYPES,
                        ALL_SIZE_TICK_TYPES,
                    )
                    .await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn skip_ticks_recorded_before_subscription() {
            let (provider, _, price_tick_store, size_tick_store) =
                create_provider_with_stores().await;

            populate_ticks(&price_tick_store, &size_tick_store, sample_time()).await;
            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            let history = provider
                .history(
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
            let (provider, _, price_tick_store, size_tick_store) =
                create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = provider
                .history(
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
            let (provider, _, price_tick_store, size_tick_store) =
                create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = provider
                .history(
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
            let (provider, _, price_tick_store, size_tick_store) =
                create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = provider
                .history(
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
            let (provider, _, price_tick_store, size_tick_store) =
                create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let only_size = provider
                .history(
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
            let (provider, _, price_tick_store, size_tick_store) =
                create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Utc::now()).await;

            let history = provider
                .history(sample_contract().id(), DateTime::<Utc>::MIN_UTC, &[], &[])
                .await
                .unwrap();

            assert!(history.price_ticks().is_empty());
            assert!(history.size_ticks().is_empty());
        }
    }

    mod latest_bar {
        use super::*;

        #[tokio::test]
        async fn return_latest_bar_recorded_after_subscription() {
            let (provider, bar_store) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;
            let time = Utc::now().trunc_subsecs(0);

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for bar in [
                sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(1)),
                sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(2)),
                sample_bar(Duration::from_hours(1), time + chrono::Duration::minutes(3)),
            ] {
                bar_store
                    .create(sample_contract().id(), &bar)
                    .await
                    .unwrap();
            }

            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), Duration::from_mins(1))
                    .await
                    .unwrap(),
                Some(sample_bar(
                    Duration::from_mins(1),
                    time + chrono::Duration::minutes(2),
                )),
            );
        }

        #[tokio::test]
        async fn return_nothing_without_bars() {
            let (provider, _) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), Duration::from_mins(1))
                    .await
                    .unwrap(),
                None,
            );
        }

        #[tokio::test]
        async fn skip_bar_opened_before_subscription() {
            let (provider, bar_store) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;

            bar_store
                .create(
                    sample_contract().id(),
                    &sample_bar(Duration::from_mins(1), sample_time()),
                )
                .await
                .unwrap();
            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), Duration::from_mins(1))
                    .await
                    .unwrap(),
                None,
            );
        }

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (provider, _) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;

            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), Duration::from_mins(1))
                    .await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }
    }

    mod bars {
        use super::*;

        #[tokio::test]
        async fn return_bars_recorded_after_subscription() {
            let (provider, bar_store) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;
            let time = Utc::now().trunc_subsecs(0);

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for bar in [
                sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(1)),
                sample_bar(Duration::from_hours(1), time + chrono::Duration::minutes(1)),
                sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(2)),
            ] {
                bar_store
                    .create(sample_contract().id(), &bar)
                    .await
                    .unwrap();
            }

            assert_eq!(
                provider
                    .bars(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        DateTime::<Utc>::MIN_UTC,
                    )
                    .await
                    .unwrap(),
                [
                    sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(1)),
                    sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(2)),
                ],
            );
        }

        #[tokio::test]
        async fn skip_bars_opened_before_subscription() {
            let (provider, bar_store) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;

            bar_store
                .create(
                    sample_contract().id(),
                    &sample_bar(Duration::from_mins(1), sample_time()),
                )
                .await
                .unwrap();
            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                provider
                    .bars(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        DateTime::<Utc>::MIN_UTC,
                    )
                    .await
                    .unwrap(),
                [],
            );
        }

        #[tokio::test]
        async fn skip_bars_before_caller_provided_since() {
            let (provider, bar_store) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;
            let time = Utc::now().trunc_subsecs(0);

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for bar in [
                sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(1)),
                sample_bar(Duration::from_mins(1), time + chrono::Duration::minutes(2)),
            ] {
                bar_store
                    .create(sample_contract().id(), &bar)
                    .await
                    .unwrap();
            }

            assert_eq!(
                provider
                    .bars(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        time + chrono::Duration::minutes(2),
                    )
                    .await
                    .unwrap(),
                [sample_bar(
                    Duration::from_mins(1),
                    time + chrono::Duration::minutes(2),
                )],
            );
        }

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (provider, _) = create_provider_with_tick_sets(
                create_database_with_sample_contract().await,
                vec![],
            )
            .await;

            assert_eq!(
                provider
                    .bars(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        DateTime::<Utc>::MIN_UTC,
                    )
                    .await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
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

        let provider = MarketDataProvider::new(
            Arc::new(StubExternalBrokerClient::new(
                Default::default(),
                Default::default(),
                ticks,
            )),
            Arc::new(TursoContractStore::new(database.clone())),
            price_store.clone(),
            size_store.clone(),
            Arc::new(TursoBarStore::new(database.clone())),
            Arc::new(BarCalculator::new(
                Arc::new(TursoBarStore::new(database.clone())),
                &opentelemetry::global::meter("pickat"),
            )),
            Arc::new(TursoSubscriptionStore::new(database)),
            None,
            Arc::new(TransientJobProcessor::new()),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("pickat"),
        );

        provider
            .subscribe(&[sample_contract().id()].into())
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
        let client = Arc::new(StubExternalBrokerClient::new(
            Default::default(),
            Default::default(),
            vec![],
        ));
        let provider = create_provider(
            &database,
            client.clone(),
            Arc::new(TransientJobProcessor::new()),
        );

        let ids = [sample_contract().id()].into();

        provider.subscribe(&ids).await.unwrap();
        provider.subscribe(&ids).await.unwrap();

        assert_eq!(client.subscription_count(), 1);
    }

    mod unsubscribe {
        use super::*;

        #[tokio::test]
        async fn fail_for_unknown_contract() {
            let (provider, ..) = create_provider_with_stores().await;

            assert_eq!(
                provider.unsubscribe(sample_contract().id()).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_market_data_query_after_unsubscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_second_unsubscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider.unsubscribe(sample_contract().id()).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscription() {
            let (provider, client, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();
            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(client.subscription_count(), 2);
            provider.data(sample_contract().id()).await.unwrap();
        }

        #[tokio::test]
        async fn unsubscribe_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken")),
                ),
                Arc::new(TransientJobProcessor::new()),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        mod concurrency {
            use super::*;
            use crate::subscription_store::{PausedSubscriptionStore, SubscriptionStoreOperation};
            use tokio::time::timeout;

            async fn create_provider_with_paused_store(
                operation: SubscriptionStoreOperation,
            ) -> (Arc<MarketDataProvider>, Arc<PausedSubscriptionStore>) {
                let database = create_database_with_sample_contract().await;
                let store = Arc::new(PausedSubscriptionStore::new(
                    TursoSubscriptionStore::new(database.clone()),
                    operation,
                ));

                (
                    Arc::new(MarketDataProvider::new(
                        stub_client(),
                        Arc::new(TursoContractStore::new(database.clone())),
                        Arc::new(TursoPriceTickStore::new(database.clone())),
                        Arc::new(TursoSizeTickStore::new(database.clone())),
                        Arc::new(TursoBarStore::new(database.clone())),
                        Arc::new(BarCalculator::new(
                            Arc::new(TursoBarStore::new(database)),
                            &opentelemetry::global::meter("pickat"),
                        )),
                        store.clone(),
                        None,
                        Arc::new(TransientJobProcessor::new()),
                        Arc::new(ClockTimer::new()),
                        &opentelemetry::global::meter("pickat"),
                    )),
                    store,
                )
            }

            #[tokio::test]
            async fn subscribe_during_unsubscription() {
                let (provider, store) =
                    create_provider_with_paused_store(SubscriptionStoreOperation::Delete).await;

                provider
                    .subscribe(&[sample_contract().id()].into())
                    .await
                    .unwrap();

                let unsubscription = spawn({
                    let provider = provider.clone();
                    async move { provider.unsubscribe(sample_contract().id()).await }
                });
                store.wait_pause().await;
                let mut subscription = spawn({
                    let provider = provider.clone();
                    async move { provider.subscribe(&[sample_contract().id()].into()).await }
                });

                assert!(
                    timeout(Duration::from_millis(50), &mut subscription)
                        .await
                        .is_err()
                );

                store.resume();
                unsubscription.await.unwrap().unwrap();
                subscription.await.unwrap().unwrap();

                provider.data(sample_contract().id()).await.unwrap();
                assert!(
                    store
                        .get(sample_contract().id(), SubscriptionKind::MarketData)
                        .await
                        .unwrap()
                        .is_some()
                );
            }

            #[tokio::test]
            async fn unsubscribe_during_subscription() {
                let (provider, store) =
                    create_provider_with_paused_store(SubscriptionStoreOperation::Create).await;

                let subscription = spawn({
                    let provider = provider.clone();
                    async move { provider.subscribe(&[sample_contract().id()].into()).await }
                });
                store.wait_pause().await;
                let mut unsubscription = spawn({
                    let provider = provider.clone();
                    async move { provider.unsubscribe(sample_contract().id()).await }
                });

                assert!(
                    timeout(Duration::from_millis(50), &mut unsubscription)
                        .await
                        .is_err()
                );

                store.resume();
                subscription.await.unwrap().unwrap();
                unsubscription.await.unwrap().unwrap();

                assert!(!provider.is_subscribed(sample_contract().id()).await);
                assert!(
                    store
                        .get(sample_contract().id(), SubscriptionKind::MarketData)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
        }
    }

    mod limit {
        use super::*;

        async fn create_contract(database: &Database, symbol: &str) -> Contract {
            TursoContractStore::new(database.clone())
                .create(&ContractValue::new(
                    symbol.into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn reject_subscription_beyond_limit() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let client = stub_client();
            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                provider.subscribe(&[other.id()].into()).await,
                Err(MarketDataError::SubscriptionLimitReached(1)),
            );
            assert_eq!(client.subscription_count(), 1);
            assert!(!provider.is_subscribed(other.id()).await);
            assert!(
                TursoSubscriptionStore::new(database)
                    .get(other.id(), SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn reject_every_subscription_with_zero_limit() {
            let database = create_database_with_sample_contract().await;
            let client = stub_client();
            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                Arc::new(TransientJobProcessor::new()),
                Some(0),
            );

            assert_eq!(
                provider.subscribe(&[sample_contract().id()].into()).await,
                Err(MarketDataError::SubscriptionLimitReached(0)),
            );
            assert_eq!(client.subscription_count(), 0);
        }

        #[tokio::test]
        async fn allow_duplicate_subscription_at_limit() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider_with_limit(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn release_slot_on_unsubscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();
            provider.subscribe(&[other.id()].into()).await.unwrap();

            assert!(provider.is_subscribed(other.id()).await);
        }

        #[tokio::test]
        async fn release_slot_on_stream_error() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken")),
                ),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(&[other.id()].into()).await.unwrap();

            assert!(provider.is_subscribed(other.id()).await);
        }

        #[tokio::test]
        async fn release_slot_on_failed_client_subscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_market_data_subscription(Err(ExternalBrokerClientError::new(
                            "no permission",
                        ))),
                ),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            assert!(matches!(
                provider.subscribe(&[sample_contract().id()].into()).await,
                Err(MarketDataError::Client(_)),
            ));

            provider.subscribe(&[other.id()].into()).await.unwrap();

            assert!(provider.is_subscribed(other.id()).await);
        }

        #[tokio::test]
        async fn count_restored_subscriptions_toward_limit() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            )
            .subscribe(&[sample_contract().id()].into())
            .await
            .unwrap();

            let provider = create_provider_with_limit(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(
                provider.subscribe(&[other.id()].into()).await,
                Err(MarketDataError::SubscriptionLimitReached(1)),
            );
        }
    }

    mod is_subscribed {
        use super::*;

        #[tokio::test]
        async fn return_false_initially() {
            let (provider, ..) = create_provider_with_stores().await;

            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn return_true_after_subscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert!(!provider.is_subscribed(ContractId::new(999)).await);
        }

        #[tokio::test]
        async fn return_false_after_unsubscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }
    }

    mod subscriptions {
        use super::*;

        #[tokio::test]
        async fn list_nothing_initially() {
            let (provider, ..) = create_provider_with_stores().await;

            assert_eq!(provider.subscriptions().await.unwrap(), vec![]);
        }

        #[tokio::test]
        async fn list_after_subscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            assert_eq!(
                provider.subscriptions().await.unwrap(),
                vec![sample_contract()],
            );
        }
    }

    mod bar_persistence {
        use super::*;

        fn last_tick(price: i64, time: DateTime<Utc>) -> Tick<Decimal> {
            Tick::new(TickType::Last, Decimal::new(price, 0), time)
        }

        fn last_size(size: u64, time: DateTime<Utc>) -> Tick<u64> {
            Tick::new(TickType::Last, size, time)
        }

        #[tokio::test]
        async fn persist_bar_on_bucket_rollover() {
            let database = create_database_with_sample_contract().await;
            let day_one = DateTime::parse_from_rfc3339("2026-05-19T14:30:00Z")
                .unwrap()
                .into();
            let day_two = DateTime::parse_from_rfc3339("2026-05-20T14:30:00Z")
                .unwrap()
                .into();
            let (provider, bar_store) = create_provider_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, day_one), last_tick(110, day_two)],
                    vec![last_size(5, day_one), last_size(3, day_two)],
                )],
            )
            .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            let bars = bar_store
                .history(
                    sample_contract().id(),
                    Duration::from_hours(24),
                    DateTime::<Utc>::MIN_UTC,
                )
                .await
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(
                bars[0].opened_at(),
                DateTime::parse_from_rfc3339("2026-05-19T00:00:00Z")
                    .unwrap()
                    .to_utc(),
            );
            assert_eq!(bars[0].close(), Decimal::new(100, 0));
            assert_eq!(bars[0].volume(), 5);
            assert_eq!(bars[0].trade_count(), 1);
        }

        #[tokio::test]
        async fn persist_carry_forward_bars_for_empty_buckets() {
            let database = create_database_with_sample_contract().await;
            let day_one = DateTime::parse_from_rfc3339("2026-05-19T14:30:00Z")
                .unwrap()
                .into();
            let day_four = DateTime::parse_from_rfc3339("2026-05-22T14:30:00Z")
                .unwrap()
                .into();
            let (provider, bar_store) = create_provider_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, day_one), last_tick(110, day_four)],
                    vec![last_size(5, day_one), last_size(7, day_four)],
                )],
            )
            .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            let bars = bar_store
                .history(
                    sample_contract().id(),
                    Duration::from_hours(24),
                    DateTime::<Utc>::MIN_UTC,
                )
                .await
                .unwrap();

            assert_eq!(bars.len(), 3);
            assert_eq!(bars[0].close(), Decimal::new(100, 0));
            assert_eq!(bars[0].volume(), 5);
            assert_eq!(bars[1].volume(), 0);
            assert_eq!(bars[1].close(), Decimal::new(100, 0));
            assert_eq!(bars[2].volume(), 0);
            assert_eq!(bars[2].close(), Decimal::new(100, 0));
        }

        #[tokio::test]
        async fn persist_bars_for_every_interval() {
            let database = create_database_with_sample_contract().await;
            let open = DateTime::parse_from_rfc3339("2026-05-21T15:59:00Z")
                .unwrap()
                .into();
            let rollover = DateTime::parse_from_rfc3339("2026-05-21T16:01:00Z")
                .unwrap()
                .into();
            let (provider, bar_store) = create_provider_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, open), last_tick(110, rollover)],
                    vec![last_size(5, open), last_size(3, rollover)],
                )],
            )
            .await;

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            for (interval, count) in [
                (Duration::from_mins(1), 2),
                (Duration::from_mins(5), 1),
                (Duration::from_mins(15), 1),
                (Duration::from_mins(30), 1),
                (Duration::from_hours(1), 1),
                (Duration::from_hours(4), 1),
                (Duration::from_hours(24), 0),
            ] {
                assert_eq!(
                    bar_store
                        .history(sample_contract().id(), interval, DateTime::<Utc>::MIN_UTC)
                        .await
                        .unwrap()
                        .len(),
                    count,
                    "{interval:?}",
                );
            }
        }

        #[tokio::test]
        async fn reset_bar_states_on_resubscription() {
            let database = create_database_with_sample_contract().await;
            let late = DateTime::parse_from_rfc3339("2026-05-21T15:05:00Z")
                .unwrap()
                .into();
            let open = DateTime::parse_from_rfc3339("2026-05-21T14:59:00Z")
                .unwrap()
                .into();
            let rollover = DateTime::parse_from_rfc3339("2026-05-21T15:01:00Z")
                .unwrap()
                .into();
            let client = Arc::new(
                StubExternalBrokerClient::new(
                    Default::default(),
                    Default::default(),
                    vec![TickSet::new(
                        vec![last_tick(100, late)],
                        vec![last_size(5, late)],
                    )],
                )
                .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken")),
            );
            let bar_store = Arc::new(TursoBarStore::new(database.clone()));
            let provider = MarketDataProvider::new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                bar_store.clone(),
                Arc::new(BarCalculator::new(
                    bar_store.clone(),
                    &opentelemetry::global::meter("pickat"),
                )),
                Arc::new(TursoSubscriptionStore::new(database)),
                None,
                Arc::new(TransientJobProcessor::new()),
                Arc::new(ClockTimer::new()),
                &opentelemetry::global::meter("pickat"),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            client
                .enqueue_ticks(vec![TickSet::new(
                    vec![last_tick(100, open), last_tick(110, rollover)],
                    vec![last_size(5, open), last_size(3, rollover)],
                )])
                .await;
            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                bar_store
                    .history(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        DateTime::<Utc>::MIN_UTC,
                    )
                    .await
                    .unwrap()
                    .first()
                    .map(|bar| bar.opened_at()),
                Some(open),
            );
        }
    }

    mod persistence {
        use super::*;

        #[tokio::test]
        async fn persist_market_data_subscription() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();

            let subscriptions = store.list(SubscriptionKind::MarketData).await.unwrap();

            assert_eq!(subscriptions.len(), 1);
            assert_eq!(subscriptions[0].contract_id(), sample_contract().id());
        }

        #[tokio::test]
        async fn delete_market_data_subscription_on_unsubscription() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn keep_other_subscription_kinds_on_unsubscription() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            store
                .create(&Subscription::new(
                    sample_contract().id(),
                    SubscriptionKind::MarketDepth,
                    sample_time(),
                ))
                .await
                .unwrap();
            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn skip_unsubscribed_contract_on_restore() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            let client = stub_client();
            let provider = create_provider(
                &database,
                client.clone(),
                Arc::new(TransientJobProcessor::new()),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(client.subscription_count(), 0);
            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn restore_market_data_subscription_across_restart() {
            let database = create_database_with_sample_contract().await;
            create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            )
            .subscribe(&[sample_contract().id()].into())
            .await
            .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            assert!(!provider.is_subscribed(sample_contract().id()).await);

            provider.restore_subscriptions().await.unwrap();

            assert!(provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn restore_preserves_market_data_subscription_time() {
            let database = create_database_with_sample_contract().await;
            TursoSubscriptionStore::new(database.clone())
                .create(&Subscription::new(
                    sample_contract().id(),
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(
                provider.subscription(sample_contract().id()).await.unwrap(),
                Some(sample_time()),
            );
        }

        #[tokio::test]
        async fn restore_latest_and_delete_excess_subscriptions() {
            let database = create_test_database().await;
            let contract_store = TursoContractStore::new(database.clone());
            let subscription_store = TursoSubscriptionStore::new(database.clone());

            let mut ids = vec![];

            for (symbol, hours) in [("AAPL", 0), ("MSFT", 1), ("GOOG", 2)] {
                let id = contract_store
                    .create(&ContractValue::new(
                        symbol.into(),
                        Currency::Usd,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap()
                    .id();
                subscription_store
                    .create(&Subscription::new(
                        id,
                        SubscriptionKind::MarketData,
                        sample_time() + chrono::Duration::hours(hours),
                    ))
                    .await
                    .unwrap();
                ids.push(id);
            }

            let client = stub_client();
            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                Arc::new(TransientJobProcessor::new()),
                Some(2),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(client.subscription_count(), 2);
            assert!(provider.is_subscribed(ids[2]).await);
            assert!(provider.is_subscribed(ids[1]).await);
            assert!(!provider.is_subscribed(ids[0]).await);
            assert_eq!(
                subscription_store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .len(),
                2,
            );
            assert!(
                subscription_store
                    .get(ids[0], SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn fail_when_a_subscription_cannot_be_restored() {
            let database = create_database_with_sample_contract().await;
            TursoSubscriptionStore::new(database.clone())
                .create(&Subscription::new(
                    sample_contract().id(),
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            let provider = create_provider(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_market_data_subscription(Err(ExternalBrokerClientError::new(
                            "max number of tickers has been reached",
                        ))),
                ),
                Arc::new(TransientJobProcessor::new()),
            );

            assert!(provider.restore_subscriptions().await.is_err());
        }

        // A subscription can stay persisted while its live stream is absent, for
        // example after a failed restoration or re-subscription. Such a contract
        // must be reported as unsubscribed rather than served with the last
        // persisted ticks.
        #[tokio::test]
        async fn treat_persisted_subscription_without_live_stream_as_unsubscribed() {
            let database = create_database_with_sample_contract().await;
            TursoSubscriptionStore::new(database.clone())
                .create(&Subscription::new(
                    sample_contract().id(),
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();
            TursoPriceTickStore::new(database.clone())
                .create(sample_contract().id(), &sample_price_ticks(sample_time()))
                .await
                .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            assert!(!provider.is_subscribed(sample_contract().id()).await);
            assert_eq!(
                provider.data(sample_contract().id()).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
            assert_eq!(
                provider
                    .history(sample_contract().id(), DateTime::<Utc>::MIN_UTC, &[], &[],)
                    .await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }
    }

    mod metrics {
        use super::*;
        use crate::test::{counter_value, histogram_count, meter_provider};
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::InMemoryMetricExporter;

        async fn process(tick_sets: Vec<TickSet>) -> InMemoryMetricExporter {
            let database = create_database_with_sample_contract().await;
            let (meter_provider, exporter) = meter_provider();
            let provider = MarketDataProvider::new(
                Arc::new(StubExternalBrokerClient::new(
                    Default::default(),
                    Default::default(),
                    tick_sets,
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(BarCalculator::new(
                    Arc::new(TursoBarStore::new(database.clone())),
                    &meter_provider.meter("pickat"),
                )),
                Arc::new(TursoSubscriptionStore::new(database)),
                None,
                Arc::new(TransientJobProcessor::new()),
                Arc::new(ClockTimer::new()),
                &meter_provider.meter("pickat"),
            );

            provider
                .subscribe(&[sample_contract().id()].into())
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }
            meter_provider.force_flush().unwrap();

            exporter
        }

        fn tick_count(
            exporter: &InMemoryMetricExporter,
            kind: &'static str,
            r#type: TickType,
        ) -> Option<u64> {
            counter_value(
                exporter,
                "ticks",
                &[
                    KeyValue::new("kind", kind),
                    KeyValue::new("type", r#type.to_string()),
                ],
            )
        }

        #[tokio::test]
        async fn count_ticks_per_kind_and_type() {
            let exporter = process(vec![
                TickSet::new(
                    vec![
                        Tick::new(TickType::Bid, Decimal::new(15000, 2), sample_time()),
                        Tick::new(TickType::Ask, Decimal::new(15100, 2), sample_time()),
                    ],
                    vec![Tick::new(TickType::Bid, 100u64, sample_time())],
                ),
                TickSet::new(
                    vec![Tick::new(
                        TickType::Bid,
                        Decimal::new(15050, 2),
                        sample_time(),
                    )],
                    vec![],
                ),
            ])
            .await;

            assert_eq!(tick_count(&exporter, "price", TickType::Bid), Some(2));
            assert_eq!(tick_count(&exporter, "price", TickType::Ask), Some(1));
            assert_eq!(tick_count(&exporter, "size", TickType::Bid), Some(1));
            assert_eq!(tick_count(&exporter, "size", TickType::Ask), None);
        }

        #[tokio::test]
        async fn record_processing_duration_per_tick_set() {
            let exporter = process(vec![
                TickSet::new(sample_price_ticks(sample_time()), vec![]),
                TickSet::new(vec![], sample_size_ticks(sample_time())),
                TickSet::new(vec![], vec![]),
            ])
            .await;

            assert_eq!(
                histogram_count(&exporter, "tick.processing.duration"),
                Some(3)
            );
        }
    }
}
