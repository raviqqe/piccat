//! A market depth provider.

mod error;
mod subscription;

pub use self::error::MarketDepthError;
use self::subscription::MarketDepthSubscription;
use crate::{
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    subscription::{Subscription, SubscriptionKind},
    subscription_store::SubscriptionStore,
};
use alloc::sync::Arc;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use piccat_core::{
    Contract, ContractId, MarketDepth, MarketDepthEvent, Timer, TransientJobProcessor,
};
use scc::{HashMap, hash_map::Entry};
use tokio::{spawn, sync::Semaphore};
use tracing::warn;

const MARKET_DEPTH_LEVELS: usize = 20;
const SUBSCRIPTION_STREAM_ENDED_MESSAGE: &str = "subscription stream ended";

/// A market depth provider.
pub struct MarketDepthProvider {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
    subscription_limit: usize,
    subscription_permits: Arc<Semaphore>,
    transient_job_processor: Arc<TransientJobProcessor>,
    timer: Arc<dyn Timer + Send + Sync>,
    subscriptions: Arc<HashMap<ContractId, MarketDepthSubscription>>,
}

impl MarketDepthProvider {
    /// Creates a market depth provider.
    pub fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
        subscription_limit: Option<usize>,
        transient_job_processor: Arc<TransientJobProcessor>,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Self {
        let subscription_limit = subscription_limit
            .unwrap_or(usize::MAX)
            .min(Semaphore::MAX_PERMITS);

        Self {
            client,
            contract_store,
            subscription_store,
            subscription_limit,
            subscription_permits: Arc::new(Semaphore::new(subscription_limit)),
            transient_job_processor,
            timer,
            subscriptions: Default::default(),
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), MarketDepthError> {
        let subscriptions = self
            .subscription_store
            .list(SubscriptionKind::MarketDepth)
            .await?;

        if subscriptions.len() > self.subscription_limit {
            warn!(
                limit = self.subscription_limit,
                total = subscriptions.len(),
                "deleting market depth subscriptions beyond the limit",
            );
        }

        for subscription in subscriptions.iter().take(self.subscription_limit) {
            self.start_subscription(subscription, self.timer.now().await)
                .await?;
        }

        for subscription in subscriptions.iter().skip(self.subscription_limit) {
            self.subscription_store
                .delete(subscription.contract_id(), SubscriptionKind::MarketDepth)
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
    pub async fn subscriptions(&self) -> Result<Vec<Contract>, MarketDepthError> {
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

    /// Subscribes to updates for a contract.
    pub async fn subscribe(&self, contract_id: ContractId) -> Result<(), MarketDepthError> {
        let subscribed_at = self.timer.now().await;

        self.start_subscription(
            &Subscription::new(contract_id, SubscriptionKind::MarketDepth, subscribed_at),
            subscribed_at,
        )
        .await
    }

    async fn start_subscription(
        &self,
        subscription: &Subscription,
        time: DateTime<Utc>,
    ) -> Result<(), MarketDepthError> {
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
            .map_err(|_| MarketDepthError::SubscriptionLimitReached(self.subscription_limit))?;
        let contract = self.contract_store.get(contract_id).await?;
        let mut stream = self
            .client
            .subscribe_market_depth(&contract, MARKET_DEPTH_LEVELS)
            .await?;

        self.subscription_store.create(subscription).await?;

        let mut occupied = entry.insert_entry(MarketDepthSubscription::new(
            MarketDepth::new(vec![], vec![], time),
            permit,
        ));

        let subscriptions = self.subscriptions.clone();
        let consumer = spawn(async move {
            let error = loop {
                match stream.next().await {
                    Some(Ok(event)) => {
                        subscriptions
                            .update_async(&contract_id, |_, subscription| {
                                let depth = subscription.depth_mut();

                                match event {
                                    MarketDepthEvent::Update(update) => depth.apply(update),
                                    MarketDepthEvent::Reset(time) => depth.reset(time),
                                }
                            })
                            .await;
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

            Ok::<_, MarketDepthError>(())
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
    pub async fn unsubscribe(&self, contract_id: ContractId) -> Result<(), MarketDepthError> {
        let Entry::Occupied(entry) = self.subscriptions.entry_async(contract_id).await else {
            return Err(MarketDepthError::ContractNotSubscribed(contract_id));
        };

        self.subscription_store
            .delete(contract_id, SubscriptionKind::MarketDepth)
            .await?;
        drop(entry.remove());

        Ok(())
    }

    /// Returns a snapshot for a contract.
    pub async fn depth(&self, contract_id: ContractId) -> Result<MarketDepth, MarketDepthError> {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.error().cloned().map_or_else(
                    || Ok(subscription.depth().clone()),
                    |error| Err(error.into()),
                )
            })
            .await
            .ok_or(MarketDepthError::ContractNotSubscribed(contract_id))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoSubscriptionStore,
        external_broker_client::StubExternalBrokerClient, store::turso::create_test_database,
    };
    use core::time::Duration;
    use piccat_core::{
        ClockTimer, ContractValue, Currency, MarketDepthOperation, MarketDepthSide,
        MarketDepthUpdate,
    };
    use rust_decimal::Decimal;
    use tokio::{task::yield_now, time::timeout};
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
    ) -> MarketDepthProvider {
        create_provider_with_limit(database, client, transient_job_processor, None)
    }

    fn create_provider_with_limit(
        database: &Database,
        client: Arc<StubExternalBrokerClient>,
        transient_job_processor: Arc<TransientJobProcessor>,
        subscription_limit: Option<usize>,
    ) -> MarketDepthProvider {
        MarketDepthProvider::new(
            client,
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoSubscriptionStore::new(database.clone())),
            subscription_limit,
            transient_job_processor,
            Arc::new(ClockTimer::new()),
        )
    }

    async fn create_provider_with_depth(
        updates: Vec<MarketDepthUpdate>,
    ) -> (MarketDepthProvider, Arc<StubExternalBrokerClient>) {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_depth_updates(updates),
        );

        (
            create_provider(
                &database,
                client.clone(),
                Arc::new(TransientJobProcessor::new()),
            ),
            client,
        )
    }

    async fn create_provider_with_stream_error(
        error: ExternalBrokerClientError,
    ) -> (MarketDepthProvider, Arc<TransientJobProcessor>) {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_depth_stream_error(error),
        );
        let transient_job_processor = Arc::new(TransientJobProcessor::new());

        (
            create_provider(&database, client, transient_job_processor.clone()),
            transient_job_processor,
        )
    }

    mod subscribe {
        use super::*;

        #[tokio::test]
        async fn request_depth_without_market_data() {
            let (provider, client) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            assert_eq!(client.subscription_count(), 0);
            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn skip_duplicate_subscription() {
            let (provider, client) = create_provider_with_depth(vec![]).await;
            let id = sample_contract().id();

            provider.subscribe(id).await.unwrap();
            provider.subscribe(id).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn fail_when_client_subscription_fails() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_depth_subscription(Err(ExternalBrokerClientError::new(
                            "no entitlement",
                        ))),
                ),
                Arc::new(TransientJobProcessor::new()),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id()).await,
                Err(MarketDepthError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn fail_unsubscribe_for_unknown_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(
                provider.unsubscribe(sample_contract().id()).await,
                Err(MarketDepthError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn drop_book_after_unsubscribe() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider.depth(sample_contract().id()).await,
                Err(MarketDepthError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscribe() {
            let (provider, client) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();
            provider.subscribe(sample_contract().id()).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 2);
            provider.depth(sample_contract().id()).await.unwrap();
        }

        mod concurrency {
            use super::*;
            use crate::subscription_store::{PausedSubscriptionStore, SubscriptionStoreOperation};

            async fn create_provider_with_paused_store(
                operation: SubscriptionStoreOperation,
            ) -> (Arc<MarketDepthProvider>, Arc<PausedSubscriptionStore>) {
                let database = create_database_with_sample_contract().await;
                let store = Arc::new(PausedSubscriptionStore::new(
                    TursoSubscriptionStore::new(database.clone()),
                    operation,
                ));

                (
                    Arc::new(MarketDepthProvider::new(
                        stub_client(),
                        Arc::new(TursoContractStore::new(database)),
                        store.clone(),
                        None,
                        Arc::new(TransientJobProcessor::new()),
                        Arc::new(ClockTimer::new()),
                    )),
                    store,
                )
            }

            #[tokio::test]
            async fn subscribe_during_unsubscription() {
                let (provider, store) =
                    create_provider_with_paused_store(SubscriptionStoreOperation::Delete).await;

                provider.subscribe(sample_contract().id()).await.unwrap();

                let unsubscription = spawn({
                    let provider = provider.clone();
                    async move { provider.unsubscribe(sample_contract().id()).await }
                });
                store.wait_pause().await;
                let mut subscription = spawn({
                    let provider = provider.clone();
                    async move { provider.subscribe(sample_contract().id()).await }
                });

                assert!(
                    timeout(Duration::from_millis(50), &mut subscription)
                        .await
                        .is_err()
                );

                store.resume();
                unsubscription.await.unwrap().unwrap();
                subscription.await.unwrap().unwrap();

                provider.depth(sample_contract().id()).await.unwrap();
                assert!(
                    store
                        .get(sample_contract().id(), SubscriptionKind::MarketDepth)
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
                    async move { provider.subscribe(sample_contract().id()).await }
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
                        .get(sample_contract().id(), SubscriptionKind::MarketDepth)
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

            provider.subscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider.subscribe(other.id()).await,
                Err(MarketDepthError::SubscriptionLimitReached(1)),
            );
            assert_eq!(client.depth_subscription_count(), 1);
            assert!(!provider.is_subscribed(other.id()).await);
            assert!(
                TursoSubscriptionStore::new(database)
                    .get(other.id(), SubscriptionKind::MarketDepth)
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
                provider.subscribe(sample_contract().id()).await,
                Err(MarketDepthError::SubscriptionLimitReached(0)),
            );
            assert_eq!(client.depth_subscription_count(), 0);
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

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.subscribe(sample_contract().id()).await.unwrap();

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

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();
            provider.subscribe(other.id()).await.unwrap();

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
                        .enqueue_depth_stream_error(ExternalBrokerClientError::new(
                            "stream broken",
                        )),
                ),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(other.id()).await.unwrap();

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
                        .enqueue_depth_subscription(Err(ExternalBrokerClientError::new(
                            "no entitlement",
                        ))),
                ),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id()).await,
                Err(MarketDepthError::Client(_)),
            ));

            provider.subscribe(other.id()).await.unwrap();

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
            .subscribe(sample_contract().id())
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
                provider.subscribe(other.id()).await,
                Err(MarketDepthError::SubscriptionLimitReached(1)),
            );
        }
    }

    mod book {
        use super::*;

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(
                provider.depth(sample_contract().id()).await,
                Err(MarketDepthError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn return_empty_book_when_no_updates() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();
            yield_now().await;

            let depth = provider.depth(sample_contract().id()).await.unwrap();

            assert!(depth.bids().is_empty());
            assert!(depth.asks().is_empty());
        }

        #[tokio::test]
        async fn populate_book_from_inserts() {
            let time = sample_time();
            let (provider, _) = create_provider_with_depth(vec![
                MarketDepthUpdate::new(
                    MarketDepthSide::Bid,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15010, 2),
                    200,
                    Some("ARCA".into()),
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Bid,
                    MarketDepthOperation::Insert,
                    1,
                    Decimal::new(15005, 2),
                    300,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15020, 2),
                    150,
                    Some("NSDQ".into()),
                    time,
                ),
            ])
            .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            let depth = provider.depth(sample_contract().id()).await.unwrap();

            assert_eq!(depth.time(), time);
            assert_eq!(depth.bids().len(), 2);
            assert_eq!(depth.bids()[0].price(), Decimal::new(15010, 2));
            assert_eq!(depth.bids()[0].market_maker(), Some("ARCA"));
            assert_eq!(depth.bids()[1].price(), Decimal::new(15005, 2));
            assert_eq!(depth.bids()[1].market_maker(), None);
            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15020, 2));
        }

        #[tokio::test]
        async fn return_full_book() {
            let (provider, _) = create_provider_with_depth(
                (0..6)
                    .map(|index| {
                        MarketDepthUpdate::new(
                            MarketDepthSide::Bid,
                            MarketDepthOperation::Insert,
                            index,
                            Decimal::new(15000 - i64::from(index), 2),
                            100,
                            None,
                            sample_time(),
                        )
                    })
                    .collect(),
            )
            .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..8 {
                yield_now().await;
            }

            let depth = provider.depth(sample_contract().id()).await.unwrap();

            assert_eq!(depth.bids().len(), 6);
        }

        #[tokio::test]
        async fn apply_update_and_delete() {
            let time = sample_time();
            let (provider, _) = create_provider_with_depth(vec![
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15020, 2),
                    150,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    1,
                    Decimal::new(15025, 2),
                    250,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Update,
                    0,
                    Decimal::new(15022, 2),
                    175,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Delete,
                    1,
                    Decimal::ZERO,
                    0,
                    None,
                    time,
                ),
            ])
            .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            let depth = provider.depth(sample_contract().id()).await.unwrap();

            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15022, 2));
            assert_eq!(depth.asks()[0].size(), 175);
        }

        #[tokio::test]
        async fn rebuild_book_after_reset() {
            let time = sample_time();
            let later = time + chrono::Duration::seconds(1);
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_depth_updates(vec![
                            MarketDepthUpdate::new(
                                MarketDepthSide::Bid,
                                MarketDepthOperation::Insert,
                                0,
                                Decimal::new(15010, 2),
                                200,
                                None,
                                time,
                            ),
                            MarketDepthUpdate::new(
                                MarketDepthSide::Ask,
                                MarketDepthOperation::Insert,
                                0,
                                Decimal::new(15020, 2),
                                150,
                                None,
                                time,
                            ),
                        ])
                        .enqueue_depth_reset(later)
                        .enqueue_depth_updates(vec![MarketDepthUpdate::new(
                            MarketDepthSide::Bid,
                            MarketDepthOperation::Insert,
                            0,
                            Decimal::new(15005, 2),
                            300,
                            None,
                            later,
                        )]),
                ),
                Arc::new(TransientJobProcessor::new()),
            );

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            let depth = provider.depth(sample_contract().id()).await.unwrap();

            assert_eq!(depth.time(), later);
            assert_eq!(depth.bids().len(), 1);
            assert_eq!(depth.bids()[0].price(), Decimal::new(15005, 2));
            assert!(depth.asks().is_empty());
        }
    }

    mod stream_error {
        use super::*;

        #[tokio::test]
        async fn surface_stream_error_on_query() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                provider.depth(sample_contract().id()).await,
                Err(MarketDepthError::Client(ExternalBrokerClientError::new(
                    "stream broken",
                ))),
            );
        }

        #[tokio::test]
        async fn keep_returning_stream_error_across_queries() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            for _ in 0..3 {
                assert!(matches!(
                    provider.depth(sample_contract().id()).await,
                    Err(MarketDepthError::Client(_)),
                ));
            }
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_stream_error() {
            let (provider, transient_job_processor) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id()).await,
                Err(MarketDepthError::Client(_)),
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

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id()).await,
                Err(MarketDepthError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id()).await,
                Err(MarketDepthError::Client(_)),
            ));

            provider.subscribe(sample_contract().id()).await.unwrap();

            provider.depth(sample_contract().id()).await.unwrap();
        }

        #[tokio::test]
        async fn report_unsubscribed_after_stream_error() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn exclude_errored_subscription_from_list() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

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
                        .enqueue_depth_stream_error(ExternalBrokerClientError::new(
                            "stream broken",
                        )),
                ),
                Arc::new(TransientJobProcessor::new()),
            );

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.subscribe(healthy.id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions().await.unwrap(), vec![healthy]);
        }

        #[tokio::test]
        async fn report_subscribed_after_recovery() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(sample_contract().id()).await.unwrap();

            assert!(provider.is_subscribed(sample_contract().id()).await);
        }
    }

    mod is_subscribed {
        use super::*;

        #[tokio::test]
        async fn return_false_initially() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn return_true_after_subscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            assert!(provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            assert!(!provider.is_subscribed(ContractId::new(999)).await);
        }

        #[tokio::test]
        async fn return_false_after_unsubscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }
    }

    mod subscriptions {
        use super::*;

        #[tokio::test]
        async fn list_nothing_initially() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(provider.subscriptions().await.unwrap(), vec![]);
        }

        #[tokio::test]
        async fn list_after_subscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider.subscriptions().await.unwrap(),
                vec![sample_contract()],
            );
        }
    }

    mod persistence {
        use super::*;

        #[tokio::test]
        async fn persist_subscription() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            provider.subscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }

        #[tokio::test]
        async fn drop_subscription_on_unsubscribe() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert!(
                store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn restore_subscription_across_restart() {
            let database = create_database_with_sample_contract().await;
            create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            )
            .subscribe(sample_contract().id())
            .await
            .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                Arc::new(TransientJobProcessor::new()),
            );
            provider.restore_subscriptions().await.unwrap();

            assert!(provider.is_subscribed(sample_contract().id()).await);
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
                        SubscriptionKind::MarketDepth,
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

            assert_eq!(client.depth_subscription_count(), 2);
            assert!(provider.is_subscribed(ids[2]).await);
            assert!(provider.is_subscribed(ids[1]).await);
            assert!(!provider.is_subscribed(ids[0]).await);
            assert_eq!(
                subscription_store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .len(),
                2,
            );
            assert!(
                subscription_store
                    .get(ids[0], SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn ignore_other_subscription_kinds_on_restore() {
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

            assert!(!provider.is_subscribed(sample_contract().id()).await);
        }

        #[tokio::test]
        async fn keep_other_subscription_kinds_on_unsubscribe() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            store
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

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            let remaining = store.list(SubscriptionKind::MarketData).await.unwrap();

            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].kind(), SubscriptionKind::MarketData);
        }
    }
}
