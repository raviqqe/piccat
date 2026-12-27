//! A market data provider.

mod error;

pub use self::error::MarketDataError;
use crate::{
    ClientId,
    bar_calculator::BarCalculator,
    bar_store::BarStore,
    contract_lock_set::ContractLockSet,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    price_tick_store::PriceTickStore,
    shared_subscription::{SharedSubscription, SubscriptionStream},
    size_tick_store::SizeTickStore,
    subscription::{Subscription, SubscriptionKind},
    subscription_store::SubscriptionStore,
};
use alloc::{collections::BTreeSet, sync::Arc};
use core::time::Duration;
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use jiff::Timestamp;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use piccat_core::{
    Bar, BarInterval, ContractId, MarketData, MarketDataHistory, Tick, TickSet, TickType, Timer,
    TransientJobProcessor,
};
use rust_decimal::Decimal;
use scc::HashMap;
use std::time::Instant;
use tokio::{
    select, spawn,
    sync::{Semaphore, watch},
    try_join,
};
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
    subscription_locks: ContractLockSet,
    subscriptions: Arc<HashMap<ContractId, SharedSubscription<Arc<watch::Sender<()>>>>>,
}

impl MarketDataProvider {
    /// Creates a market data provider.
    #[expect(clippy::too_many_arguments)]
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
            subscription_permits: Semaphore::new(subscription_limit).into(),
            transient_job_processor,
            timer,
            metrics: Metrics::new(meter),
            subscription_locks: Default::default(),
            subscriptions: Default::default(),
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), MarketDataError> {
        for subscription in &self
            .subscription_store
            .list(SubscriptionKind::MarketData)
            .await?
        {
            match self.start_subscription(subscription).await {
                Err(MarketDataError::SubscriptionLimitReached(limit)) => {
                    warn!(
                        limit,
                        client = %subscription.client(),
                        contract = %subscription.contract_id(),
                        "deleting market data subscription beyond the limit",
                    );

                    self.subscription_store
                        .delete(
                            subscription.contract_id(),
                            SubscriptionKind::MarketData,
                            subscription.client(),
                        )
                        .await?;
                }
                result => result?,
            }
        }

        Ok(())
    }

    /// Returns whether a client subscribes to a contract.
    pub async fn is_subscribed(&self, contract_id: ContractId, client: ClientId) -> bool {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.is_subscribed(client)
            })
            .await
            .unwrap_or(false)
    }

    /// Returns IDs of contracts that a client subscribes to.
    pub async fn subscriptions(&self, client: ClientId) -> Vec<ContractId> {
        let mut ids = vec![];

        self.subscriptions
            .iter_async(|id, subscription| {
                if subscription.is_subscribed(client) {
                    ids.push(*id);
                }

                true
            })
            .await;

        ids
    }

    /// Subscribes to updates for given contracts.
    pub async fn subscribe(
        &self,
        contract_ids: &BTreeSet<ContractId>,
        client: ClientId,
    ) -> Result<(), MarketDataError> {
        for &contract_id in contract_ids {
            self.start_subscription(&Subscription::new(
                client,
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
        let client = subscription.client();

        // Do not hold entries of the map across slow operations because each of its locks covers
        // multiple contracts.
        let _lock = self.subscription_locks.lock(contract_id).await;

        if let Some((subscribed, subscribed_at)) = self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .stream()
                    .map(|stream| (subscription.is_subscribed(client), stream.subscribed_at()))
            })
            .await
            .flatten()
        {
            if subscribed {
                return Ok(());
            }

            self.subscription_store
                .create(&Subscription::new(
                    client,
                    contract_id,
                    SubscriptionKind::MarketData,
                    subscribed_at,
                ))
                .await?;

            // Start a new stream if the current one has failed in the meantime.
            if self
                .subscriptions
                .update_async(&contract_id, |_, subscription| {
                    subscription.add_client(client)
                })
                .await
                .unwrap_or(false)
            {
                return Ok(());
            }
        }

        let permit = self
            .subscription_permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| MarketDataError::SubscriptionLimitReached(self.subscription_limit))?;
        let contract = self.contract_store.get(contract_id).await?;
        let mut stream = self.client.subscribe_market_data(&contract).await?;

        self.subscription_store.create(subscription).await?;

        // Keep the entry until the end so that a failure of the stream waits for its clients.
        let mut entry = self
            .subscriptions
            .entry_async(contract_id)
            .await
            .or_default();

        let sender = Arc::new(watch::Sender::new(()));
        let bar_sender = sender.clone();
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

                        if bar_calculator.update(contract_id, &ticks).await? {
                            bar_sender.send_replace(());
                        }
                    }
                    Some(Err(error)) => break error,
                    None => {
                        break ExternalBrokerClientError::new(SUBSCRIPTION_STREAM_ENDED_MESSAGE);
                    }
                }
            };

            subscriptions
                .update_async(&contract_id, |_, subscription| subscription.fail(&error))
                .await;

            Ok::<_, MarketDataError>(())
        });

        entry.get_mut().set_stream(SubscriptionStream::new(
            sender,
            subscription.subscribed_at(),
            consumer.abort_handle(),
            permit,
        ));
        entry.get_mut().add_client(client);
        drop(entry);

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
    pub async fn unsubscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), MarketDataError> {
        let _lock = self.subscription_locks.lock(contract_id).await;

        if !self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.has_client(client)
            })
            .await
            .unwrap_or(false)
        {
            return Err(MarketDataError::ContractNotSubscribed(contract_id));
        }

        self.subscription_store
            .delete(contract_id, SubscriptionKind::MarketData, client)
            .await?;
        self.subscriptions
            .remove_if_async(&contract_id, |subscription| {
                subscription.remove_client(client);
                subscription.is_empty()
            })
            .await;

        Ok(())
    }

    /// Returns a snapshot for a contract.
    pub async fn data(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<MarketData, MarketDataError> {
        let since = self.subscribed_at(contract_id, client).await?;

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
        since: Timestamp,
        price_tick_types: &[TickType],
        size_tick_types: &[TickType],
        client: ClientId,
    ) -> Result<MarketDataHistory, MarketDataError> {
        let since = self.subscribed_at(contract_id, client).await?.max(since);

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
        client: ClientId,
    ) -> Result<Option<Bar>, MarketDataError> {
        Ok(self
            .bar_store
            .latest(
                contract_id,
                interval,
                Some(self.subscribed_at(contract_id, client).await?),
            )
            .await?)
    }

    /// Returns bars for a contract.
    pub async fn bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
        client: ClientId,
    ) -> Result<Vec<Bar>, MarketDataError> {
        Ok(self
            .bar_store
            .history(
                contract_id,
                interval,
                self.subscribed_at(contract_id, client).await?.max(since),
            )
            .await?)
    }

    /// Streams bars for a contract.
    pub async fn stream_bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
        client: ClientId,
    ) -> Result<BoxStream<'static, Result<Bar, MarketDataError>>, MarketDataError> {
        if !BarInterval::ALL.map(Duration::from).contains(&interval) {
            return Err(MarketDataError::UnsupportedInterval(interval));
        }

        let bar_store = self.bar_store.clone();
        let (receiver, bar_receiver, subscribed_at) =
            self.subscriptions
                .read_async(&contract_id, |_, subscription| {
                    let receiver = subscription.client_receiver(client)?;

                    Some(subscription.client_stream(client)?.map(|stream| {
                        (receiver, stream.state().subscribe(), stream.subscribed_at())
                    }))
                })
                .await
                .flatten()
                .ok_or(MarketDataError::ContractNotSubscribed(contract_id))??;

        Ok(stream::try_unfold(
            (receiver, bar_receiver, subscribed_at.max(since)),
            move |(mut receiver, mut bar_receiver, since)| {
                let bar_store = bar_store.clone();

                async move {
                    loop {
                        // Mark notifications as seen before reading bars so that later ones wake
                        // the stream up.
                        bar_receiver.borrow_and_update();

                        if let Some(error) = receiver.borrow().clone() {
                            return Err(error.into());
                        }

                        let bars = bar_store.history(contract_id, interval, since).await?;

                        // Bars might belong to a newer subscription if the current one is removed.
                        if receiver.is_closed() {
                            return Err(receiver.borrow().clone().map_or(
                                MarketDataError::ContractNotSubscribed(contract_id),
                                Into::into,
                            ));
                        } else if let Some(bar) = bars.last() {
                            let since = bar.opened_at() + interval;

                            return Ok::<_, MarketDataError>(Some((
                                stream::iter(bars.into_iter().map(Ok)),
                                (receiver, bar_receiver, since),
                            )));
                        }

                        // The next iteration handles an error and a closed channel.
                        select! {
                            _ = receiver.changed() => {}
                            _ = bar_receiver.changed() => {}
                        }
                    }
                }
            },
        )
        .try_flatten()
        .boxed())
    }

    async fn subscribed_at(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<Timestamp, MarketDataError> {
        Ok(self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .client_stream(client)
                    .map(|result| result.map(SubscriptionStream::subscribed_at))
            })
            .await
            .flatten()
            .ok_or(MarketDataError::ContractNotSubscribed(contract_id))??)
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
        TursoSubscriptionStore,
        external_broker_client::StubExternalBrokerClient,
        store::turso::create_test_database,
        test::{CLIENT, OTHER_CLIENT, next_minute, sample_contract, sample_time, trade},
    };
    use piccat_core::{ClockTimer, ContractValue, Currency};
    use rust_decimal::Decimal;
    use tokio::task::yield_now;
    use turso::Database;

    fn current_second() -> Timestamp {
        Timestamp::from_second(Timestamp::now().as_second()).unwrap()
    }

    fn sample_price_ticks(time: Timestamp) -> Vec<Tick<Decimal>> {
        vec![
            Tick::new(TickType::Open, Decimal::new(14900, 2), time),
            Tick::new(TickType::High, Decimal::new(15200, 2), time),
            Tick::new(TickType::Low, Decimal::new(14850, 2), time),
            Tick::new(TickType::Close, Decimal::new(15100, 2), time),
        ]
    }

    fn sample_size_ticks(time: Timestamp) -> Vec<Tick<u64>> {
        vec![
            Tick::new(TickType::Volume, 1_000_000u64, time),
            Tick::new(TickType::Last, 100u64, time),
        ]
    }

    fn sample_bar(interval: Duration, opened_at: Timestamp) -> Bar {
        Bar::new(
            interval,
            opened_at,
            Decimal::new(14900, 2),
            Decimal::new(15200, 2),
            Decimal::new(14850, 2),
            Decimal::new(15100, 2),
            1_000,
            10,
            Decimal::new(15050, 2),
        )
    }

    fn stub_client() -> Arc<StubExternalBrokerClient> {
        StubExternalBrokerClient::new(Default::default(), Default::default(), vec![]).into()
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
            BarCalculator::new(
                Arc::new(TursoBarStore::new(database.clone())),
                &opentelemetry::global::meter("piccat"),
            )
            .into(),
            Arc::new(TursoSubscriptionStore::new(database.clone())),
            subscription_limit,
            transient_job_processor,
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("piccat"),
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
            BarCalculator::new(
                Arc::new(TursoBarStore::new(database.clone())),
                &opentelemetry::global::meter("piccat"),
            )
            .into(),
            Arc::new(TursoSubscriptionStore::new(database)),
            None,
            TransientJobProcessor::new().into(),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("piccat"),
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
            BarCalculator::new(bar_store.clone(), &opentelemetry::global::meter("piccat")).into(),
            Arc::new(TursoSubscriptionStore::new(database)),
            None,
            TransientJobProcessor::new().into(),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("piccat"),
        );
        (provider, bar_store)
    }

    async fn populate_ticks(
        price_tick_store: &TursoPriceTickStore,
        size_tick_store: &TursoSizeTickStore,
        time: Timestamp,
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
            .subscribe(&[sample_contract().id()].into(), CLIENT)
            .await
            .unwrap();
        populate_ticks(&price_tick_store, &size_tick_store, Timestamp::now()).await;

        let data = provider.data(sample_contract().id(), CLIENT).await.unwrap();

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
            provider.data(sample_contract().id(), CLIENT).await,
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
        let before = current_second();
        provider
            .subscribe(&[sample_contract().id()].into(), CLIENT)
            .await
            .unwrap();
        let after = Timestamp::now();

        let data = provider.data(sample_contract().id(), CLIENT).await.unwrap();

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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                provider.data(sample_contract().id(), CLIENT).await,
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                provider
                    .history(
                        sample_contract().id(),
                        Timestamp::MIN,
                        &[TickType::Last],
                        &[TickType::Volume],
                        CLIENT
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            for _ in 0..3 {
                assert!(matches!(
                    provider.data(sample_contract().id(), CLIENT).await,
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id(), CLIENT).await,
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
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .close_streams_after_items()
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::Client(_)),
            ));

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            provider.data(sample_contract().id(), CLIENT).await.unwrap();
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
                BarCalculator::new(
                    Arc::new(TursoBarStore::new(database.clone())),
                    &opentelemetry::global::meter("piccat"),
                )
                .into(),
                Arc::new(TursoSubscriptionStore::new(database)),
                None,
                TransientJobProcessor::new().into(),
                Arc::new(ClockTimer::new()),
                &opentelemetry::global::meter("piccat"),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            assert!(matches!(
                provider.data(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::Client(_)),
            ));

            assert_eq!(
                price_tick_store
                    .latest(sample_contract().id(), Timestamp::MIN)
                    .await
                    .unwrap()
                    .len(),
                sample_price_ticks(sample_time()).len(),
            );
            assert_eq!(
                size_tick_store
                    .latest(sample_contract().id(), Timestamp::MIN)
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn exclude_errored_subscription_from_list() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions(CLIENT).await, vec![]);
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
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider.subscribe(&[healthy].into(), CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions(CLIENT).await, vec![healthy]);
        }

        #[tokio::test]
        async fn report_subscribed_after_recovery() {
            let (provider, _) =
                create_provider_with_tick_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Timestamp::now()).await;

            let history = provider
                .history(
                    sample_contract().id(),
                    Timestamp::MIN,
                    ALL_PRICE_TICK_TYPES,
                    ALL_SIZE_TICK_TYPES,
                    CLIENT,
                )
                .await
                .unwrap();

            assert_eq!(history.contract_id(), sample_contract().id());
            assert_eq!(
                history.price_ticks().len(),
                sample_price_ticks(Timestamp::now()).len(),
            );
            assert_eq!(
                history.size_ticks().len(),
                sample_size_ticks(Timestamp::now()).len(),
            );
        }

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (provider, ..) = create_provider_with_stores().await;

            assert_eq!(
                provider
                    .history(
                        sample_contract().id(),
                        Timestamp::MIN,
                        ALL_PRICE_TICK_TYPES,
                        ALL_SIZE_TICK_TYPES,
                        CLIENT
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            let history = provider
                .history(
                    sample_contract().id(),
                    Timestamp::MIN,
                    ALL_PRICE_TICK_TYPES,
                    ALL_SIZE_TICK_TYPES,
                    CLIENT,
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Timestamp::now()).await;

            let history = provider
                .history(
                    sample_contract().id(),
                    Timestamp::now() + Duration::from_hours(24),
                    ALL_PRICE_TICK_TYPES,
                    ALL_SIZE_TICK_TYPES,
                    CLIENT,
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Timestamp::now()).await;

            let history = provider
                .history(
                    sample_contract().id(),
                    Timestamp::MIN,
                    &[TickType::Close],
                    &[],
                    CLIENT,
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Timestamp::now()).await;

            let history = provider
                .history(
                    sample_contract().id(),
                    Timestamp::MIN,
                    &[],
                    &[TickType::Volume],
                    CLIENT,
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Timestamp::now()).await;

            let only_size = provider
                .history(
                    sample_contract().id(),
                    Timestamp::MIN,
                    &[],
                    &[TickType::Last],
                    CLIENT,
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            populate_ticks(&price_tick_store, &size_tick_store, Timestamp::now()).await;

            let history = provider
                .history(sample_contract().id(), Timestamp::MIN, &[], &[], CLIENT)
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
            let time = current_second();

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            bar_store
                .create(
                    sample_contract().id(),
                    &[
                        sample_bar(Duration::from_mins(1), time + Duration::from_mins(1)),
                        sample_bar(Duration::from_mins(1), time + Duration::from_mins(2)),
                        sample_bar(Duration::from_hours(1), time + Duration::from_mins(3)),
                    ],
                )
                .await
                .unwrap();

            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), Duration::from_mins(1), CLIENT)
                    .await
                    .unwrap(),
                Some(sample_bar(
                    Duration::from_mins(1),
                    time + Duration::from_mins(2),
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), Duration::from_mins(1), CLIENT)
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
                    &[sample_bar(Duration::from_mins(1), sample_time())],
                )
                .await
                .unwrap();
            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), Duration::from_mins(1), CLIENT)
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
                    .latest_bar(sample_contract().id(), Duration::from_mins(1), CLIENT)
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
            let time = current_second();

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            bar_store
                .create(
                    sample_contract().id(),
                    &[
                        sample_bar(Duration::from_mins(1), time + Duration::from_mins(1)),
                        sample_bar(Duration::from_hours(1), time + Duration::from_mins(1)),
                        sample_bar(Duration::from_mins(1), time + Duration::from_mins(2)),
                    ],
                )
                .await
                .unwrap();

            assert_eq!(
                provider
                    .bars(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        Timestamp::MIN,
                        CLIENT
                    )
                    .await
                    .unwrap(),
                [
                    sample_bar(Duration::from_mins(1), time + Duration::from_mins(1)),
                    sample_bar(Duration::from_mins(1), time + Duration::from_mins(2)),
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
                    &[sample_bar(Duration::from_mins(1), sample_time())],
                )
                .await
                .unwrap();
            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider
                    .bars(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        Timestamp::MIN,
                        CLIENT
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
            let time = current_second();

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            bar_store
                .create(
                    sample_contract().id(),
                    &[
                        sample_bar(Duration::from_mins(1), time + Duration::from_mins(1)),
                        sample_bar(Duration::from_mins(1), time + Duration::from_mins(2)),
                    ],
                )
                .await
                .unwrap();

            assert_eq!(
                provider
                    .bars(
                        sample_contract().id(),
                        Duration::from_mins(1),
                        time + Duration::from_mins(2),
                        CLIENT
                    )
                    .await
                    .unwrap(),
                [sample_bar(
                    Duration::from_mins(1),
                    time + Duration::from_mins(2),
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
                        Timestamp::MIN,
                        CLIENT
                    )
                    .await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }
    }

    mod stream_bars {
        use super::*;
        use async_trait::async_trait;
        use futures::{
            FutureExt,
            channel::mpsc::{UnboundedSender, unbounded},
            future::BoxFuture,
            poll,
        };
        use piccat_core::StoreError;
        use tokio::{sync::Mutex, time::timeout};

        const INTERVAL: Duration = Duration::from_mins(1);
        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        type TickSender = UnboundedSender<Result<TickSet, ExternalBrokerClientError>>;

        struct HookedBarStore {
            store: TursoBarStore,
            before_read: Mutex<Option<BoxFuture<'static, ()>>>,
            after_read: Mutex<Option<BoxFuture<'static, ()>>>,
        }

        #[async_trait]
        impl BarStore for HookedBarStore {
            async fn create(
                &self,
                contract_id: ContractId,
                bars: &[Bar],
            ) -> Result<(), StoreError> {
                self.store.create(contract_id, bars).await
            }

            async fn latest(
                &self,
                contract_id: ContractId,
                interval: Duration,
                since: Option<Timestamp>,
            ) -> Result<Option<Bar>, StoreError> {
                self.store.latest(contract_id, interval, since).await
            }

            async fn history(
                &self,
                contract_id: ContractId,
                interval: Duration,
                since: Timestamp,
            ) -> Result<Vec<Bar>, StoreError> {
                if let Some(hook) = self.before_read.lock().await.take() {
                    hook.await;
                }

                let bars = self.store.history(contract_id, interval, since).await;

                if let Some(hook) = self.after_read.lock().await.take() {
                    hook.await;
                }

                bars
            }
        }

        fn send_trades(sender: &TickSender, times: impl IntoIterator<Item = Timestamp>) {
            for time in times {
                sender.unbounded_send(Ok(trade(time))).unwrap();
            }
        }

        fn create_client_with_tick_streams<const N: usize>()
        -> (Arc<StubExternalBrokerClient>, [TickSender; N]) {
            let (senders, receivers) = (0..N).map(|_| unbounded()).unzip::<_, _, Vec<_>, Vec<_>>();

            (
                receivers
                    .into_iter()
                    .fold(
                        StubExternalBrokerClient::new(
                            Default::default(),
                            Default::default(),
                            vec![],
                        ),
                        StubExternalBrokerClient::enqueue_tick_stream,
                    )
                    .into(),
                senders.try_into().unwrap(),
            )
        }

        async fn create_provider_with_hooks<const N: usize>() -> (
            Arc<MarketDataProvider>,
            Arc<HookedBarStore>,
            [TickSender; N],
        ) {
            let database = create_database_with_sample_contract().await;
            let (client, senders) = create_client_with_tick_streams();
            let bar_store = Arc::new(HookedBarStore {
                store: TursoBarStore::new(database.clone()),
                before_read: Default::default(),
                after_read: Default::default(),
            });

            (
                MarketDataProvider::new(
                    client,
                    Arc::new(TursoContractStore::new(database.clone())),
                    Arc::new(TursoPriceTickStore::new(database.clone())),
                    Arc::new(TursoSizeTickStore::new(database.clone())),
                    bar_store.clone(),
                    BarCalculator::new(
                        Arc::new(TursoBarStore::new(database.clone())),
                        &opentelemetry::global::meter("piccat"),
                    )
                    .into(),
                    Arc::new(TursoSubscriptionStore::new(database)),
                    None,
                    TransientJobProcessor::new().into(),
                    Arc::new(ClockTimer::new()),
                    &opentelemetry::global::meter("piccat"),
                )
                .into(),
                bar_store,
                senders,
            )
        }

        async fn create_subscribed_provider<const N: usize>()
        -> (MarketDataProvider, [TickSender; N]) {
            let (client, senders) = create_client_with_tick_streams();
            let provider = create_provider(
                &create_database_with_sample_contract().await,
                client,
                TransientJobProcessor::new().into(),
            );

            subscribe(&provider).await;

            (provider, senders)
        }

        async fn subscribe(provider: &MarketDataProvider) {
            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
        }

        async fn stream_bars(
            provider: &MarketDataProvider,
            since: Timestamp,
        ) -> BoxStream<'static, Result<Bar, MarketDataError>> {
            provider
                .stream_bars(sample_contract().id(), INTERVAL, since, CLIENT)
                .await
                .unwrap()
        }

        async fn next(
            stream: &mut BoxStream<'static, Result<Bar, MarketDataError>>,
        ) -> Option<Result<Timestamp, MarketDataError>> {
            timeout(TEST_TIMEOUT, stream.next())
                .await
                .unwrap()
                .map(|result| result.map(|bar| bar.opened_at()))
        }

        async fn fail_subscription(provider: &MarketDataProvider, sender: &TickSender) {
            sender
                .unbounded_send(Err(ExternalBrokerClientError::new("stream broken")))
                .unwrap();

            timeout(TEST_TIMEOUT, async {
                while provider.is_subscribed(sample_contract().id(), CLIENT).await {
                    yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        async fn wait_for_bar(provider: &MarketDataProvider, opened_at: Timestamp) {
            timeout(TEST_TIMEOUT, async {
                while provider
                    .latest_bar(sample_contract().id(), INTERVAL, CLIENT)
                    .await
                    .unwrap()
                    .is_none_or(|bar| bar.opened_at() < opened_at)
                {
                    yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn yield_stored_bars_then_new_bars() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();

            send_trades(&sender, [time, time + INTERVAL, time + 2 * INTERVAL]);
            wait_for_bar(&provider, time + INTERVAL).await;

            let mut stream = stream_bars(&provider, Timestamp::UNIX_EPOCH).await;

            assert_eq!(next(&mut stream).await, Some(Ok(time)));
            assert_eq!(next(&mut stream).await, Some(Ok(time + INTERVAL)));

            for index in 3..6 {
                send_trades(&sender, [time + index * INTERVAL]);

                assert_eq!(
                    next(&mut stream).await,
                    Some(Ok(time + (index - 1) * INTERVAL)),
                );
            }
        }

        #[tokio::test]
        async fn yield_bars_stored_before_first_poll() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            send_trades(&sender, [time, time + INTERVAL]);
            wait_for_bar(&provider, time).await;
            send_trades(&sender, [time + 2 * INTERVAL]);

            assert_eq!(next(&mut stream).await, Some(Ok(time)));
            assert_eq!(next(&mut stream).await, Some(Ok(time + INTERVAL)));
        }

        #[tokio::test]
        async fn yield_bar_stored_right_after_reading_bars() {
            let (provider, bar_store, [sender]) = create_provider_with_hooks().await;

            subscribe(&provider).await;

            let time = next_minute();
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            *bar_store.after_read.lock().await = Some(
                async move {
                    send_trades(&sender, [time, time + INTERVAL]);
                    wait_for_bar(&provider, time).await;

                    // Let the consumer notify the stream.
                    for _ in 0..4 {
                        yield_now().await;
                    }
                }
                .boxed(),
            );

            assert_eq!(next(&mut stream).await, Some(Ok(time)));
        }

        #[tokio::test]
        async fn yield_bar_after_storing_following_empty_bars() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            send_trades(&sender, [time, time + 10 * INTERVAL]);

            assert_eq!(next(&mut stream).await, Some(Ok(time)));
            assert_eq!(
                provider
                    .latest_bar(sample_contract().id(), INTERVAL, CLIENT)
                    .await
                    .unwrap()
                    .unwrap()
                    .opened_at(),
                time + 9 * INTERVAL,
            );

            for index in 1..10 {
                assert_eq!(next(&mut stream).await, Some(Ok(time + index * INTERVAL)));
            }
        }

        #[tokio::test]
        async fn yield_every_bar_once_across_resubscription() {
            let (provider, [sender, other_sender]) = create_subscribed_provider().await;
            // Leave a margin not to open the first bar before the resubscription.
            let time = next_minute() + INTERVAL;

            send_trades(&sender, [time, time + INTERVAL]);
            wait_for_bar(&provider, time).await;
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            subscribe(&provider).await;

            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            send_trades(
                &other_sender,
                [
                    time + INTERVAL + Duration::from_secs(30),
                    time + 2 * INTERVAL,
                    time + 3 * INTERVAL,
                ],
            );

            for index in 0..3 {
                assert_eq!(next(&mut stream).await, Some(Ok(time + index * INTERVAL)));
            }
        }

        #[tokio::test]
        async fn include_bar_opened_at_since() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();

            send_trades(&sender, [time, time + INTERVAL, time + 2 * INTERVAL]);
            wait_for_bar(&provider, time + INTERVAL).await;

            assert_eq!(
                next(&mut stream_bars(&provider, time + INTERVAL).await).await,
                Some(Ok(time + INTERVAL)),
            );
        }

        #[tokio::test]
        async fn skip_bars_opened_before_subscription() {
            let before = current_second();
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();

            send_trades(&sender, [time - 5 * INTERVAL, time, time + INTERVAL]);

            assert!(
                next(&mut stream_bars(&provider, Timestamp::MIN).await)
                    .await
                    .unwrap()
                    .unwrap()
                    >= before,
            );
        }

        #[tokio::test]
        async fn skip_bars_of_other_intervals() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();
            let mut stream = provider
                .stream_bars(
                    sample_contract().id(),
                    Duration::from_mins(5),
                    Timestamp::MIN,
                    CLIENT,
                )
                .await
                .unwrap();

            send_trades(&sender, (0..15).map(|index| time + index * INTERVAL));

            for _ in 0..2 {
                assert_eq!(
                    timeout(TEST_TIMEOUT, stream.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap()
                        .interval(),
                    Duration::from_mins(5),
                );
            }
        }

        #[tokio::test]
        async fn skip_bars_of_other_contracts() {
            let database = create_database_with_sample_contract().await;
            let other = TursoContractStore::new(database.clone())
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();
            let (client, [sender, other_sender]) = create_client_with_tick_streams();
            let provider = create_provider(&database, client, TransientJobProcessor::new().into());

            subscribe(&provider).await;
            provider.subscribe(&[other].into(), CLIENT).await.unwrap();

            let time = next_minute();
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;
            let mut other_stream = provider
                .stream_bars(other, INTERVAL, Timestamp::MIN, CLIENT)
                .await
                .unwrap();

            send_trades(&other_sender, [time, time + INTERVAL]);
            assert_eq!(next(&mut other_stream).await, Some(Ok(time)));

            send_trades(&sender, [time + INTERVAL, time + 2 * INTERVAL]);
            assert_eq!(next(&mut stream).await, Some(Ok(time + INTERVAL)));
        }

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (provider, ..) = create_provider_with_stores().await;

            assert_eq!(
                provider
                    .stream_bars(sample_contract().id(), INTERVAL, Timestamp::MIN, CLIENT)
                    .await
                    .err(),
                Some(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn reject_unsupported_interval() {
            let (provider, [_sender]) = create_subscribed_provider().await;

            assert_eq!(
                provider
                    .stream_bars(
                        sample_contract().id(),
                        Duration::from_mins(2),
                        Timestamp::MIN,
                        CLIENT
                    )
                    .await
                    .err(),
                Some(MarketDataError::UnsupportedInterval(Duration::from_mins(2))),
            );
        }

        #[tokio::test]
        async fn yield_bar_after_unsubscription_of_other_client() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            assert!(poll!(stream.next()).is_pending());

            provider
                .subscribe(&[sample_contract().id()].into(), OTHER_CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), OTHER_CLIENT)
                .await
                .unwrap();
            send_trades(&sender, [time, time + INTERVAL]);

            assert_eq!(next(&mut stream).await, Some(Ok(time)));
        }

        #[tokio::test]
        async fn end_with_error_on_unsubscription() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            send_trades(&sender, [time, time + INTERVAL]);
            assert_eq!(next(&mut stream).await, Some(Ok(time)));

            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                next(&mut stream).await,
                Some(Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                ))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_error_on_unsubscription_with_other_client() {
            let (provider, [_sender]) = create_subscribed_provider().await;

            provider
                .subscribe(&[sample_contract().id()].into(), OTHER_CLIENT)
                .await
                .unwrap();

            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            assert!(poll!(stream.next()).is_pending());

            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                next(&mut stream).await,
                Some(Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                ))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_error_on_resubscription() {
            let (provider, [_sender, other_sender]) = create_subscribed_provider().await;
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            subscribe(&provider).await;

            let time = next_minute();

            send_trades(&other_sender, [time, time + INTERVAL]);
            wait_for_bar(&provider, time).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                ))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_error_on_resubscription_right_before_reading_bars() {
            let (provider, bar_store, [_sender, other_sender]) = create_provider_with_hooks().await;

            subscribe(&provider).await;

            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            *bar_store.before_read.lock().await = Some(
                async move {
                    provider
                        .unsubscribe(sample_contract().id(), CLIENT)
                        .await
                        .unwrap();
                    subscribe(&provider).await;

                    let time = next_minute();

                    send_trades(&other_sender, [time, time + INTERVAL]);
                    wait_for_bar(&provider, time).await;
                }
                .boxed(),
            );

            assert_eq!(
                next(&mut stream).await,
                Some(Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                ))),
            );
        }

        #[tokio::test]
        async fn end_with_error_before_stored_bars_on_subscription_failure() {
            let (provider, [sender]) = create_subscribed_provider().await;
            let time = next_minute();
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            send_trades(&sender, [time, time + INTERVAL]);
            fail_subscription(&provider, &sender).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Err(MarketDataError::Client(
                    ExternalBrokerClientError::new("stream broken")
                ))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_original_error_on_resubscription_after_failure() {
            let (provider, [sender, _other_sender]) = create_subscribed_provider().await;
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            fail_subscription(&provider, &sender).await;
            subscribe(&provider).await;

            assert_eq!(
                next(&mut stream).await,
                Some(Err(MarketDataError::Client(
                    ExternalBrokerClientError::new("stream broken")
                ))),
            );
        }

        #[tokio::test]
        async fn release_store_on_drop() {
            let (provider, [_sender]) = create_subscribed_provider().await;
            let count = Arc::strong_count(&provider.bar_store);
            let mut stream = stream_bars(&provider, Timestamp::MIN).await;

            assert!(poll!(stream.next()).is_pending());
            assert!(Arc::strong_count(&provider.bar_store) > count);

            drop(stream);

            assert_eq!(Arc::strong_count(&provider.bar_store), count);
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
            BarCalculator::new(
                Arc::new(TursoBarStore::new(database.clone())),
                &opentelemetry::global::meter("piccat"),
            )
            .into(),
            Arc::new(TursoSubscriptionStore::new(database)),
            None,
            TransientJobProcessor::new().into(),
            Arc::new(ClockTimer::new()),
            &opentelemetry::global::meter("piccat"),
        );

        provider
            .subscribe(&[sample_contract().id()].into(), CLIENT)
            .await
            .unwrap();
        yield_now().await;

        let id = sample_contract().id();

        let price_ticks = price_store.latest(id, Timestamp::MIN).await.unwrap();

        assert_eq!(price_ticks.len(), 1);
        assert_eq!(price_ticks[0].r#type(), TickType::Close);

        let size_ticks = size_store.latest(id, Timestamp::MIN).await.unwrap();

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
            TransientJobProcessor::new().into(),
        );

        let ids = [sample_contract().id()].into();

        provider.subscribe(&ids, CLIENT).await.unwrap();
        provider.subscribe(&ids, CLIENT).await.unwrap();

        assert_eq!(client.subscription_count(), 1);
    }

    mod unsubscribe {
        use super::*;

        #[tokio::test]
        async fn fail_for_unknown_contract() {
            let (provider, ..) = create_provider_with_stores().await;

            assert_eq!(
                provider.unsubscribe(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_market_data_query_after_unsubscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.data(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_second_unsubscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.unsubscribe(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscription() {
            let (provider, client, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert_eq!(client.subscription_count(), 2);
            provider.data(sample_contract().id(), CLIENT).await.unwrap();
        }

        #[tokio::test]
        async fn unsubscribe_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.data(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        mod concurrency {
            use super::*;
            use crate::subscription_store::{PausedSubscriptionStore, SubscriptionStoreOperation};
            use futures::channel::mpsc::unbounded;
            use tokio::time::timeout;

            async fn create_provider_with_paused_store(
                client: Arc<StubExternalBrokerClient>,
                operation: SubscriptionStoreOperation,
            ) -> (
                Arc<MarketDataProvider>,
                Arc<PausedSubscriptionStore>,
                Database,
            ) {
                let database = create_database_with_sample_contract().await;
                let store = Arc::new(PausedSubscriptionStore::new(
                    TursoSubscriptionStore::new(database.clone()),
                    operation,
                ));

                (
                    MarketDataProvider::new(
                        client,
                        Arc::new(TursoContractStore::new(database.clone())),
                        Arc::new(TursoPriceTickStore::new(database.clone())),
                        Arc::new(TursoSizeTickStore::new(database.clone())),
                        Arc::new(TursoBarStore::new(database.clone())),
                        BarCalculator::new(
                            Arc::new(TursoBarStore::new(database.clone())),
                            &opentelemetry::global::meter("piccat"),
                        )
                        .into(),
                        store.clone(),
                        None,
                        TransientJobProcessor::new().into(),
                        Arc::new(ClockTimer::new()),
                        &opentelemetry::global::meter("piccat"),
                    )
                    .into(),
                    store,
                    database,
                )
            }

            #[tokio::test]
            async fn subscribe_during_unsubscription() {
                let (provider, store, _) = create_provider_with_paused_store(
                    stub_client(),
                    SubscriptionStoreOperation::Delete,
                )
                .await;

                provider
                    .subscribe(&[sample_contract().id()].into(), CLIENT)
                    .await
                    .unwrap();

                let unsubscription = spawn({
                    let provider = provider.clone();
                    async move { provider.unsubscribe(sample_contract().id(), CLIENT).await }
                });
                store.wait_pause().await;
                let mut subscription = spawn({
                    let provider = provider.clone();
                    async move {
                        provider
                            .subscribe(&[sample_contract().id()].into(), CLIENT)
                            .await
                    }
                });

                assert!(
                    timeout(Duration::from_millis(50), &mut subscription)
                        .await
                        .is_err()
                );

                store.resume();
                unsubscription.await.unwrap().unwrap();
                subscription.await.unwrap().unwrap();

                provider.data(sample_contract().id(), CLIENT).await.unwrap();
                assert_eq!(
                    store
                        .list(SubscriptionKind::MarketData)
                        .await
                        .unwrap()
                        .len(),
                    1,
                );
            }

            #[tokio::test]
            async fn unsubscribe_during_subscription() {
                let (provider, store, _) = create_provider_with_paused_store(
                    stub_client(),
                    SubscriptionStoreOperation::Create,
                )
                .await;

                let subscription = spawn({
                    let provider = provider.clone();
                    async move {
                        provider
                            .subscribe(&[sample_contract().id()].into(), CLIENT)
                            .await
                    }
                });
                store.wait_pause().await;
                let mut unsubscription = spawn({
                    let provider = provider.clone();
                    async move { provider.unsubscribe(sample_contract().id(), CLIENT).await }
                });

                assert!(
                    timeout(Duration::from_millis(50), &mut unsubscription)
                        .await
                        .is_err()
                );

                store.resume();
                subscription.await.unwrap().unwrap();
                unsubscription.await.unwrap().unwrap();

                assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
                assert!(
                    store
                        .list(SubscriptionKind::MarketData)
                        .await
                        .unwrap()
                        .is_empty()
                );
            }

            #[tokio::test]
            async fn use_other_contracts_during_subscription() {
                let (provider, store, database) = create_provider_with_paused_store(
                    stub_client(),
                    SubscriptionStoreOperation::Create,
                )
                .await;
                let contract_store = TursoContractStore::new(database);
                let mut ids = vec![];

                for index in 0..16 {
                    let id = contract_store
                        .create(&ContractValue::new(
                            index.to_string(),
                            Currency::Usd,
                            "SMART".into(),
                        ))
                        .await
                        .unwrap();
                    let subscription = spawn({
                        let provider = provider.clone();
                        async move { provider.subscribe(&[id].into(), CLIENT).await }
                    });

                    store.wait_pause().await;
                    store.resume();
                    subscription.await.unwrap().unwrap();
                    ids.push(id);
                }

                let subscription = spawn({
                    let provider = provider.clone();
                    async move {
                        provider
                            .subscribe(&[sample_contract().id()].into(), CLIENT)
                            .await
                    }
                });
                store.wait_pause().await;

                timeout(Duration::from_secs(5), async {
                    assert_eq!(provider.subscriptions(CLIENT).await.len(), ids.len());

                    for id in ids {
                        provider.data(id, CLIENT).await.unwrap();
                        provider.unsubscribe(id, CLIENT).await.unwrap();
                    }
                })
                .await
                .unwrap();

                store.resume();
                subscription.await.unwrap().unwrap();
            }

            #[tokio::test]
            async fn subscribe_during_unsubscription_of_other_client() {
                let client = stub_client();
                let (provider, store, _) = create_provider_with_paused_store(
                    client.clone(),
                    SubscriptionStoreOperation::Delete,
                )
                .await;
                let ids = [sample_contract().id()].into();

                provider.subscribe(&ids, OTHER_CLIENT).await.unwrap();

                let unsubscription = spawn({
                    let provider = provider.clone();
                    async move {
                        provider
                            .unsubscribe(sample_contract().id(), OTHER_CLIENT)
                            .await
                    }
                });
                store.wait_pause().await;
                let mut subscription = spawn({
                    let provider = provider.clone();
                    async move { provider.subscribe(&ids, CLIENT).await }
                });

                assert!(
                    timeout(Duration::from_millis(50), &mut subscription)
                        .await
                        .is_err()
                );

                store.resume();
                unsubscription.await.unwrap().unwrap();
                subscription.await.unwrap().unwrap();

                assert_eq!(client.subscription_count(), 2);
                assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
                assert_eq!(
                    store
                        .list(SubscriptionKind::MarketData)
                        .await
                        .unwrap()
                        .iter()
                        .map(Subscription::client)
                        .collect::<Vec<_>>(),
                    [CLIENT],
                );
            }

            #[tokio::test]
            async fn subscribe_during_first_subscription_of_other_client() {
                let client = stub_client();
                let (provider, store, _) = create_provider_with_paused_store(
                    client.clone(),
                    SubscriptionStoreOperation::Create,
                )
                .await;

                let subscriptions = [CLIENT, OTHER_CLIENT].map(|client| {
                    let provider = provider.clone();

                    spawn(async move {
                        provider
                            .subscribe(&[sample_contract().id()].into(), client)
                            .await
                    })
                });

                for _ in &subscriptions {
                    store.wait_pause().await;
                    store.resume();
                }

                for subscription in subscriptions {
                    subscription.await.unwrap().unwrap();
                }

                assert_eq!(client.subscription_count(), 1);

                for client in [CLIENT, OTHER_CLIENT] {
                    assert!(provider.is_subscribed(sample_contract().id(), client).await);
                }
            }

            #[tokio::test]
            async fn fail_stream_during_subscription_of_other_client() {
                let (sender, receiver) = unbounded();
                let client = Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_tick_stream(receiver),
                );
                let (provider, store, _) = create_provider_with_paused_store(
                    client.clone(),
                    SubscriptionStoreOperation::Create,
                )
                .await;
                let subscribe = |client| {
                    let provider = provider.clone();

                    spawn(async move {
                        provider
                            .subscribe(&[sample_contract().id()].into(), client)
                            .await
                    })
                };

                let subscription = subscribe(CLIENT);
                store.wait_pause().await;
                store.resume();
                subscription.await.unwrap().unwrap();

                let subscription = subscribe(OTHER_CLIENT);
                store.wait_pause().await;
                sender
                    .unbounded_send(Err(ExternalBrokerClientError::new("stream broken")))
                    .unwrap();

                timeout(Duration::from_secs(5), async {
                    while provider.is_subscribed(sample_contract().id(), CLIENT).await {
                        yield_now().await;
                    }
                })
                .await
                .unwrap();

                store.resume();
                // The new stream saves the subscription again.
                store.wait_pause().await;
                store.resume();
                subscription.await.unwrap().unwrap();

                assert_eq!(client.subscription_count(), 2);
                assert!(
                    provider
                        .is_subscribed(sample_contract().id(), OTHER_CLIENT)
                        .await
                );
                assert_eq!(
                    provider.data(sample_contract().id(), CLIENT).await,
                    Err(MarketDataError::Client(ExternalBrokerClientError::new(
                        "stream broken"
                    ))),
                );
            }
        }
    }

    mod clients {
        use super::*;
        use futures::channel::mpsc::{UnboundedSender, unbounded};
        use tokio::time::timeout;

        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        async fn create_provider_with_tick_stream() -> (
            MarketDataProvider,
            Arc<StubExternalBrokerClient>,
            Database,
            UnboundedSender<Result<TickSet, ExternalBrokerClientError>>,
        ) {
            let database = create_database_with_sample_contract().await;
            let (sender, receiver) = unbounded();
            let client = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_tick_stream(receiver),
            );

            (
                create_provider_with_limit(
                    &database,
                    client.clone(),
                    TransientJobProcessor::new().into(),
                    Some(1),
                ),
                client,
                database,
                sender,
            )
        }

        async fn subscribe(provider: &MarketDataProvider, client: ClientId) {
            provider
                .subscribe(&[sample_contract().id()].into(), client)
                .await
                .unwrap();
        }

        async fn fail_stream(
            provider: &MarketDataProvider,
            sender: &UnboundedSender<Result<TickSet, ExternalBrokerClientError>>,
        ) {
            sender
                .unbounded_send(Err(ExternalBrokerClientError::new("stream broken")))
                .unwrap();

            timeout(TEST_TIMEOUT, async {
                while provider.is_subscribed(sample_contract().id(), CLIENT).await {
                    yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn share_stream() {
            let (provider, client, _, _sender) = create_provider_with_tick_stream().await;

            for client in [CLIENT, OTHER_CLIENT] {
                subscribe(&provider, client).await;
            }

            assert_eq!(client.subscription_count(), 1);

            for client in [CLIENT, OTHER_CLIENT] {
                assert!(provider.is_subscribed(sample_contract().id(), client).await);
                assert_eq!(
                    provider.subscriptions(client).await,
                    [sample_contract().id()],
                );
            }
        }

        #[tokio::test]
        async fn hide_subscription_of_other_client() {
            let (provider, _, _, _sender) = create_provider_with_tick_stream().await;
            let id = sample_contract().id();
            let interval = Duration::from_mins(1);
            let error = MarketDataError::ContractNotSubscribed(id);

            subscribe(&provider, CLIENT).await;

            assert!(!provider.is_subscribed(id, OTHER_CLIENT).await);
            assert_eq!(provider.subscriptions(OTHER_CLIENT).await, []);
            assert_eq!(provider.data(id, OTHER_CLIENT).await.as_ref(), Err(&error),);
            assert_eq!(
                provider
                    .history(id, Timestamp::MIN, &[], &[], OTHER_CLIENT)
                    .await
                    .as_ref(),
                Err(&error),
            );
            assert_eq!(
                provider
                    .latest_bar(id, interval, OTHER_CLIENT)
                    .await
                    .as_ref(),
                Err(&error),
            );
            assert_eq!(
                provider
                    .bars(id, interval, Timestamp::MIN, OTHER_CLIENT)
                    .await
                    .as_ref(),
                Err(&error),
            );
            assert_eq!(
                provider
                    .stream_bars(id, interval, Timestamp::MIN, OTHER_CLIENT)
                    .await
                    .err()
                    .as_ref(),
                Some(&error),
            );
            assert_eq!(
                provider.unsubscribe(id, OTHER_CLIENT).await.as_ref(),
                Err(&error),
            );
            assert!(provider.is_subscribed(id, CLIENT).await);
        }

        #[tokio::test]
        async fn end_stream_with_last_client() {
            let (provider, _, _, sender) = create_provider_with_tick_stream().await;

            for client in [CLIENT, OTHER_CLIENT] {
                subscribe(&provider, client).await;
            }

            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(!sender.is_closed());
            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
            assert!(
                provider
                    .is_subscribed(sample_contract().id(), OTHER_CLIENT)
                    .await
            );

            provider
                .unsubscribe(sample_contract().id(), OTHER_CLIENT)
                .await
                .unwrap();

            timeout(TEST_TIMEOUT, async {
                while !sender.is_closed() {
                    yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn share_data_since_first_subscription() {
            let (provider, _, database, _sender) = create_provider_with_tick_stream().await;
            let id = sample_contract().id();
            let store = TursoSubscriptionStore::new(database.clone());

            store
                .create(&Subscription::new(
                    CLIENT,
                    id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();
            TursoPriceTickStore::new(database)
                .create(id, &sample_price_ticks(sample_time()))
                .await
                .unwrap();
            provider.restore_subscriptions().await.unwrap();
            subscribe(&provider, OTHER_CLIENT).await;

            for client in [CLIENT, OTHER_CLIENT] {
                assert_eq!(provider.subscribed_at(id, client).await, Ok(sample_time()));
                assert_eq!(
                    provider.data(id, client).await.unwrap().close(),
                    Some(Decimal::new(15100, 2)),
                );
            }

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .map(|subscription| (subscription.client(), subscription.subscribed_at()))
                    .collect::<BTreeSet<_>>(),
                [CLIENT, OTHER_CLIENT]
                    .map(|client| (client, sample_time()))
                    .into(),
            );
        }

        #[tokio::test]
        async fn keep_error_on_resubscription_of_other_client() {
            let (provider, client, _, sender) = create_provider_with_tick_stream().await;
            let id = sample_contract().id();

            for client in [CLIENT, OTHER_CLIENT] {
                subscribe(&provider, client).await;
            }

            fail_stream(&provider, &sender).await;
            subscribe(&provider, OTHER_CLIENT).await;

            assert!(provider.is_subscribed(id, OTHER_CLIENT).await);
            assert!(!provider.is_subscribed(id, CLIENT).await);
            assert_eq!(
                provider.data(id, CLIENT).await,
                Err(MarketDataError::Client(ExternalBrokerClientError::new(
                    "stream broken"
                ))),
            );

            subscribe(&provider, CLIENT).await;

            assert!(provider.is_subscribed(id, CLIENT).await);
            assert_eq!(client.subscription_count(), 2);
        }

        #[tokio::test]
        async fn release_slot_only_on_last_unsubscription() {
            let (provider, _, database, _sender) = create_provider_with_tick_stream().await;
            let other = TursoContractStore::new(database)
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            for client in [CLIENT, OTHER_CLIENT] {
                subscribe(&provider, client).await;
            }

            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscribe(&[other].into(), CLIENT).await,
                Err(MarketDataError::SubscriptionLimitReached(1)),
            );
            assert!(
                provider
                    .is_subscribed(sample_contract().id(), OTHER_CLIENT)
                    .await
            );

            provider
                .unsubscribe(sample_contract().id(), OTHER_CLIENT)
                .await
                .unwrap();
            provider.subscribe(&[other].into(), CLIENT).await.unwrap();
        }

        #[tokio::test]
        async fn restore_subscriptions() {
            let (_, client, database, _sender) = create_provider_with_tick_stream().await;
            let store = TursoSubscriptionStore::new(database.clone());

            for (client, time) in [
                (CLIENT, sample_time()),
                (OTHER_CLIENT, sample_time() + Duration::from_hours(1)),
            ] {
                store
                    .create(&Subscription::new(
                        client,
                        sample_contract().id(),
                        SubscriptionKind::MarketData,
                        time,
                    ))
                    .await
                    .unwrap();
            }

            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider.restore_subscriptions().await.unwrap();

            assert_eq!(client.subscription_count(), 1);

            for client in [CLIENT, OTHER_CLIENT] {
                assert_eq!(
                    provider.subscribed_at(sample_contract().id(), client).await,
                    Ok(sample_time() + Duration::from_hours(1)),
                );
            }
        }
    }

    mod limit {
        use super::*;

        async fn create_contract(database: &Database, symbol: &str) -> ContractId {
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
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscribe(&[other].into(), CLIENT).await,
                Err(MarketDataError::SubscriptionLimitReached(1)),
            );
            assert_eq!(client.subscription_count(), 1);
            assert!(!provider.is_subscribed(other, CLIENT).await);
            assert!(
                TursoSubscriptionStore::new(database)
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .all(|subscription| subscription.contract_id() != other)
            );
        }

        #[tokio::test]
        async fn reject_every_subscription_with_zero_limit() {
            let database = create_database_with_sample_contract().await;
            let client = stub_client();
            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                TransientJobProcessor::new().into(),
                Some(0),
            );

            assert_eq!(
                provider
                    .subscribe(&[sample_contract().id()].into(), CLIENT)
                    .await,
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
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn release_slot_on_unsubscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider.subscribe(&[other].into(), CLIENT).await.unwrap();

            assert!(provider.is_subscribed(other, CLIENT).await);
        }

        #[tokio::test]
        async fn release_slot_on_stream_error() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_tick_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .into(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(&[other].into(), CLIENT).await.unwrap();

            assert!(provider.is_subscribed(other, CLIENT).await);
        }

        #[tokio::test]
        async fn release_slot_on_failed_client_subscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_market_data_subscription(Err(ExternalBrokerClientError::new(
                        "no permission",
                    )))
                    .into(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            assert!(matches!(
                provider
                    .subscribe(&[sample_contract().id()].into(), CLIENT)
                    .await,
                Err(MarketDataError::Client(_)),
            ));

            provider.subscribe(&[other].into(), CLIENT).await.unwrap();

            assert!(provider.is_subscribed(other, CLIENT).await);
        }

        #[tokio::test]
        async fn count_restored_subscriptions_toward_limit() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            )
            .subscribe(&[sample_contract().id()].into(), CLIENT)
            .await
            .unwrap();

            let provider = create_provider_with_limit(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
                Some(1),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(
                provider.subscribe(&[other].into(), CLIENT).await,
                Err(MarketDataError::SubscriptionLimitReached(1)),
            );
        }
    }

    mod is_subscribed {
        use super::*;

        #[tokio::test]
        async fn return_false_initially() {
            let (provider, ..) = create_provider_with_stores().await;

            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn return_true_after_subscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert!(!provider.is_subscribed(ContractId::new(999), CLIENT).await);
        }

        #[tokio::test]
        async fn return_false_after_unsubscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }
    }

    mod subscriptions {
        use super::*;

        #[tokio::test]
        async fn list_nothing_initially() {
            let (provider, ..) = create_provider_with_stores().await;

            assert_eq!(provider.subscriptions(CLIENT).await, vec![]);
        }

        #[tokio::test]
        async fn list_after_subscription() {
            let (provider, ..) = create_provider_with_stores().await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscriptions(CLIENT).await,
                vec![sample_contract().id()]
            );
        }
    }

    mod bar_persistence {
        use super::*;

        fn last_tick(price: i64, time: Timestamp) -> Tick<Decimal> {
            Tick::new(TickType::Last, Decimal::new(price, 0), time)
        }

        fn last_size(size: u64, time: Timestamp) -> Tick<u64> {
            Tick::new(TickType::Last, size, time)
        }

        #[tokio::test]
        async fn persist_bar_on_bucket_rollover() {
            let database = create_database_with_sample_contract().await;
            let day_one = "2026-05-19T14:30:00Z".parse().unwrap();
            let day_two = "2026-05-20T14:30:00Z".parse().unwrap();
            let (provider, bar_store) = create_provider_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, day_one), last_tick(110, day_two)],
                    vec![last_size(5, day_one), last_size(3, day_two)],
                )],
            )
            .await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            let bars = bar_store
                .history(
                    sample_contract().id(),
                    Duration::from_hours(24),
                    Timestamp::MIN,
                )
                .await
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].opened_at(), "2026-05-19T00:00:00Z".parse().unwrap());
            assert_eq!(bars[0].close(), Decimal::new(100, 0));
            assert_eq!(bars[0].volume(), 5);
            assert_eq!(bars[0].trade_count(), 1);
        }

        #[tokio::test]
        async fn persist_carry_forward_bars_for_empty_buckets() {
            let database = create_database_with_sample_contract().await;
            let day_one = "2026-05-19T14:30:00Z".parse().unwrap();
            let day_four = "2026-05-22T14:30:00Z".parse().unwrap();
            let (provider, bar_store) = create_provider_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, day_one), last_tick(110, day_four)],
                    vec![last_size(5, day_one), last_size(7, day_four)],
                )],
            )
            .await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            for _ in 0..4 {
                yield_now().await;
            }

            let bars = bar_store
                .history(
                    sample_contract().id(),
                    Duration::from_hours(24),
                    Timestamp::MIN,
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
            let open = "2026-05-21T15:59:00Z".parse().unwrap();
            let rollover = "2026-05-21T16:01:00Z".parse().unwrap();
            let (provider, bar_store) = create_provider_with_tick_sets(
                database,
                vec![TickSet::new(
                    vec![last_tick(100, open), last_tick(110, rollover)],
                    vec![last_size(5, open), last_size(3, rollover)],
                )],
            )
            .await;

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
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
                        .history(sample_contract().id(), interval, Timestamp::MIN)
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
            let late = "2026-05-21T15:05:00Z".parse().unwrap();
            let open = "2026-05-21T14:59:00Z".parse().unwrap();
            let rollover = "2026-05-21T15:01:00Z".parse().unwrap();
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
                BarCalculator::new(bar_store.clone(), &opentelemetry::global::meter("piccat"))
                    .into(),
                Arc::new(TursoSubscriptionStore::new(database)),
                None,
                TransientJobProcessor::new().into(),
                Arc::new(ClockTimer::new()),
                &opentelemetry::global::meter("piccat"),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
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
                .subscribe(&[sample_contract().id()].into(), CLIENT)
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
                        Timestamp::MIN,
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
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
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
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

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
                    CLIENT,
                    sample_contract().id(),
                    SubscriptionKind::MarketDepth,
                    sample_time(),
                ))
                .await
                .unwrap();
            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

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
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            let client = stub_client();
            let provider = create_provider(
                &database,
                client.clone(),
                TransientJobProcessor::new().into(),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(client.subscription_count(), 0);
            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn restore_market_data_subscription_across_restart() {
            let database = create_database_with_sample_contract().await;
            create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            )
            .subscribe(&[sample_contract().id()].into(), CLIENT)
            .await
            .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );

            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);

            provider.restore_subscriptions().await.unwrap();

            assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn restore_preserves_market_data_subscription_time() {
            let database = create_database_with_sample_contract().await;
            TursoSubscriptionStore::new(database.clone())
                .create(&Subscription::new(
                    CLIENT,
                    sample_contract().id(),
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(
                provider
                    .subscribed_at(sample_contract().id(), CLIENT)
                    .await
                    .unwrap(),
                sample_time(),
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
                    .unwrap();
                subscription_store
                    .create(&Subscription::new(
                        CLIENT,
                        id,
                        SubscriptionKind::MarketData,
                        sample_time() + Duration::from_hours(hours),
                    ))
                    .await
                    .unwrap();
                ids.push(id);
            }

            let client = stub_client();
            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                TransientJobProcessor::new().into(),
                Some(2),
            );
            provider.restore_subscriptions().await.unwrap();

            assert_eq!(client.subscription_count(), 2);
            assert!(provider.is_subscribed(ids[2], CLIENT).await);
            assert!(provider.is_subscribed(ids[1], CLIENT).await);
            assert!(!provider.is_subscribed(ids[0], CLIENT).await);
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
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .all(|subscription| subscription.contract_id() != ids[0])
            );
        }

        #[tokio::test]
        async fn fail_when_a_subscription_cannot_be_restored() {
            let database = create_database_with_sample_contract().await;
            TursoSubscriptionStore::new(database.clone())
                .create(&Subscription::new(
                    CLIENT,
                    sample_contract().id(),
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            let provider = create_provider(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_market_data_subscription(Err(ExternalBrokerClientError::new(
                        "max number of tickers has been reached",
                    )))
                    .into(),
                TransientJobProcessor::new().into(),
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
                    CLIENT,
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
                TransientJobProcessor::new().into(),
            );

            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
            assert_eq!(
                provider.data(sample_contract().id(), CLIENT).await,
                Err(MarketDataError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
            assert_eq!(
                provider
                    .history(sample_contract().id(), Timestamp::MIN, &[], &[], CLIENT)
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
                BarCalculator::new(
                    Arc::new(TursoBarStore::new(database.clone())),
                    &meter_provider.meter("piccat"),
                )
                .into(),
                Arc::new(TursoSubscriptionStore::new(database)),
                None,
                TransientJobProcessor::new().into(),
                Arc::new(ClockTimer::new()),
                &meter_provider.meter("piccat"),
            );

            provider
                .subscribe(&[sample_contract().id()].into(), CLIENT)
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
