//! A market depth provider.

mod error;

pub use self::error::MarketDepthError;
use crate::{
    ClientId,
    contract_lock_set::ContractLockSet,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    shared_subscription::{SharedSubscription, SubscriptionStream},
    subscription::{Subscription, SubscriptionKind},
    subscription_store::SubscriptionStore,
};
use alloc::sync::Arc;
use futures::StreamExt;
use jiff::Timestamp;
use piccat_core::{ContractId, MarketDepth, MarketDepthEvent, Timer, TransientJobProcessor};
use scc::HashMap;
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
    subscription_locks: ContractLockSet,
    subscriptions: Arc<HashMap<ContractId, SharedSubscription<MarketDepth>>>,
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
            subscription_permits: Semaphore::new(subscription_limit).into(),
            transient_job_processor,
            timer,
            subscription_locks: Default::default(),
            subscriptions: Default::default(),
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), MarketDepthError> {
        for subscription in &self
            .subscription_store
            .list(SubscriptionKind::MarketDepth)
            .await?
        {
            match self
                .start_subscription(subscription, self.timer.now().await)
                .await
            {
                Err(MarketDepthError::SubscriptionLimitReached(limit)) => {
                    warn!(
                        limit,
                        client = %subscription.client(),
                        contract = %subscription.contract_id(),
                        "deleting market depth subscription beyond the limit",
                    );

                    self.subscription_store
                        .delete(
                            subscription.contract_id(),
                            SubscriptionKind::MarketDepth,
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

    /// Subscribes to updates for a contract.
    pub async fn subscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), MarketDepthError> {
        let subscribed_at = self.timer.now().await;

        self.start_subscription(
            &Subscription::new(
                client,
                contract_id,
                SubscriptionKind::MarketDepth,
                subscribed_at,
            ),
            subscribed_at,
        )
        .await
    }

    async fn start_subscription(
        &self,
        subscription: &Subscription,
        time: Timestamp,
    ) -> Result<(), MarketDepthError> {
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
                    SubscriptionKind::MarketDepth,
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
            .map_err(|_| MarketDepthError::SubscriptionLimitReached(self.subscription_limit))?;
        let contract = self.contract_store.get(contract_id).await?;
        let mut stream = self
            .client
            .subscribe_market_depth(&contract, MARKET_DEPTH_LEVELS)
            .await?;

        self.subscription_store.create(subscription).await?;

        // Keep the entry until the end so that a failure of the stream waits for its clients.
        let mut entry = self
            .subscriptions
            .entry_async(contract_id)
            .await
            .or_default();

        let subscriptions = self.subscriptions.clone();
        let consumer = spawn(async move {
            let error = loop {
                match stream.next().await {
                    Some(Ok(event)) => {
                        subscriptions
                            .update_async(&contract_id, |_, subscription| {
                                if let Some(stream) = subscription.stream_mut() {
                                    match event {
                                        MarketDepthEvent::Update(update) => {
                                            stream.state_mut().apply(update);
                                        }
                                        MarketDepthEvent::Reset(time) => {
                                            stream.state_mut().reset(time);
                                        }
                                    }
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
                .update_async(&contract_id, |_, subscription| subscription.fail(&error))
                .await;

            Ok::<_, MarketDepthError>(())
        });

        entry.get_mut().set_stream(SubscriptionStream::new(
            MarketDepth::new(vec![], vec![], time),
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
    ) -> Result<(), MarketDepthError> {
        let _lock = self.subscription_locks.lock(contract_id).await;

        if !self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.has_client(client)
            })
            .await
            .unwrap_or(false)
        {
            return Err(MarketDepthError::ContractNotSubscribed(contract_id));
        }

        self.subscription_store
            .delete(contract_id, SubscriptionKind::MarketDepth, client)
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
    pub async fn depth(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<MarketDepth, MarketDepthError> {
        Ok(self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .client_stream(client)
                    .map(|result| result.map(|stream| stream.state().clone()))
            })
            .await
            .flatten()
            .ok_or(MarketDepthError::ContractNotSubscribed(contract_id))??)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoSubscriptionStore,
        external_broker_client::StubExternalBrokerClient,
        store::turso::create_test_database,
        test::{CLIENT, OTHER_CLIENT, sample_contract, sample_time},
    };
    use core::time::Duration;
    use piccat_core::{
        ClockTimer, ContractValue, Currency, MarketDepthOperation, MarketDepthSide,
        MarketDepthUpdate,
    };
    use rust_decimal::Decimal;
    use tokio::{task::yield_now, time::timeout};
    use turso::Database;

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
                TransientJobProcessor::new().into(),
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

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(client.subscription_count(), 0);
            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn skip_duplicate_subscription() {
            let (provider, client) = create_provider_with_depth(vec![]).await;
            let id = sample_contract().id();

            provider.subscribe(id, CLIENT).await.unwrap();
            provider.subscribe(id, CLIENT).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn fail_when_client_subscription_fails() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_subscription(Err(ExternalBrokerClientError::new(
                        "no entitlement",
                    )))
                    .into(),
                TransientJobProcessor::new().into(),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn fail_unsubscribe_for_unknown_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(
                provider.unsubscribe(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn drop_book_after_unsubscribe() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.depth(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscribe() {
            let (provider, client) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(client.depth_subscription_count(), 2);
            provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();
        }

        mod concurrency {
            use super::*;
            use crate::subscription_store::{PausedSubscriptionStore, SubscriptionStoreOperation};

            async fn create_provider_with_paused_store(
                operation: SubscriptionStoreOperation,
            ) -> (
                Arc<MarketDepthProvider>,
                Arc<PausedSubscriptionStore>,
                Database,
            ) {
                let database = create_database_with_sample_contract().await;
                let store = Arc::new(PausedSubscriptionStore::new(
                    TursoSubscriptionStore::new(database.clone()),
                    operation,
                ));

                (
                    MarketDepthProvider::new(
                        stub_client(),
                        Arc::new(TursoContractStore::new(database.clone())),
                        store.clone(),
                        None,
                        TransientJobProcessor::new().into(),
                        Arc::new(ClockTimer::new()),
                    )
                    .into(),
                    store,
                    database,
                )
            }

            #[tokio::test]
            async fn subscribe_during_unsubscription() {
                let (provider, store, _) =
                    create_provider_with_paused_store(SubscriptionStoreOperation::Delete).await;

                provider
                    .subscribe(sample_contract().id(), CLIENT)
                    .await
                    .unwrap();

                let unsubscription = spawn({
                    let provider = provider.clone();
                    async move { provider.unsubscribe(sample_contract().id(), CLIENT).await }
                });
                store.wait_pause().await;
                let mut subscription = spawn({
                    let provider = provider.clone();
                    async move { provider.subscribe(sample_contract().id(), CLIENT).await }
                });

                assert!(
                    timeout(Duration::from_millis(50), &mut subscription)
                        .await
                        .is_err()
                );

                store.resume();
                unsubscription.await.unwrap().unwrap();
                subscription.await.unwrap().unwrap();

                provider
                    .depth(sample_contract().id(), CLIENT)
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
            async fn unsubscribe_during_subscription() {
                let (provider, store, _) =
                    create_provider_with_paused_store(SubscriptionStoreOperation::Create).await;

                let subscription = spawn({
                    let provider = provider.clone();
                    async move { provider.subscribe(sample_contract().id(), CLIENT).await }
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
                        .list(SubscriptionKind::MarketDepth)
                        .await
                        .unwrap()
                        .is_empty()
                );
            }

            #[tokio::test]
            async fn use_other_contracts_during_subscription() {
                let (provider, store, database) =
                    create_provider_with_paused_store(SubscriptionStoreOperation::Create).await;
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
                        async move { provider.subscribe(id, CLIENT).await }
                    });

                    store.wait_pause().await;
                    store.resume();
                    subscription.await.unwrap().unwrap();
                    ids.push(id);
                }

                let subscription = spawn({
                    let provider = provider.clone();
                    async move { provider.subscribe(sample_contract().id(), CLIENT).await }
                });
                store.wait_pause().await;

                timeout(Duration::from_secs(5), async {
                    assert_eq!(provider.subscriptions(CLIENT).await.len(), ids.len());

                    for id in ids {
                        provider.depth(id, CLIENT).await.unwrap();
                        provider.unsubscribe(id, CLIENT).await.unwrap();
                    }
                })
                .await
                .unwrap();

                store.resume();
                subscription.await.unwrap().unwrap();
            }
        }
    }

    mod clients {
        use super::*;

        async fn create_provider_with_limited_client(
            client: Arc<StubExternalBrokerClient>,
        ) -> MarketDepthProvider {
            create_provider_with_limit(
                &create_database_with_sample_contract().await,
                client,
                TransientJobProcessor::new().into(),
                Some(1),
            )
        }

        #[tokio::test]
        async fn share_stream_until_last_unsubscription() {
            let client = stub_client();
            let provider = create_provider_with_limited_client(client.clone()).await;
            let id = sample_contract().id();

            for client in [CLIENT, OTHER_CLIENT] {
                provider.subscribe(id, client).await.unwrap();
            }

            provider.unsubscribe(id, CLIENT).await.unwrap();

            assert_eq!(
                provider.depth(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::ContractNotSubscribed(id)),
            );
            provider
                .depth(sample_contract().id(), OTHER_CLIENT)
                .await
                .unwrap();

            provider.subscribe(id, CLIENT).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 1);

            for client in [CLIENT, OTHER_CLIENT] {
                provider.unsubscribe(id, client).await.unwrap();
            }

            provider.subscribe(id, CLIENT).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 2);
        }

        #[tokio::test]
        async fn hide_subscription_of_other_client() {
            let provider = create_provider_with_limited_client(stub_client()).await;
            let id = sample_contract().id();

            provider.subscribe(id, CLIENT).await.unwrap();

            assert!(!provider.is_subscribed(id, OTHER_CLIENT).await);
            assert_eq!(provider.subscriptions(OTHER_CLIENT).await, []);
            assert_eq!(
                provider.depth(sample_contract().id(), OTHER_CLIENT).await,
                Err(MarketDepthError::ContractNotSubscribed(id)),
            );
            assert_eq!(
                provider.unsubscribe(id, OTHER_CLIENT).await,
                Err(MarketDepthError::ContractNotSubscribed(id)),
            );
            provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn keep_error_on_resubscription_of_other_client() {
            let client = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_stream_error(ExternalBrokerClientError::new("stream broken")),
            );
            let provider = create_provider_with_limited_client(client.clone()).await;
            let id = sample_contract().id();

            provider.subscribe(id, CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(id, OTHER_CLIENT).await.unwrap();

            provider
                .depth(sample_contract().id(), OTHER_CLIENT)
                .await
                .unwrap();
            assert_eq!(
                provider.depth(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::Client(ExternalBrokerClientError::new(
                    "stream broken"
                ))),
            );

            provider.subscribe(id, CLIENT).await.unwrap();

            provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            assert_eq!(client.depth_subscription_count(), 2);
        }

        #[tokio::test]
        async fn restore_subscriptions() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());

            for client in [CLIENT, OTHER_CLIENT] {
                store
                    .create(&Subscription::new(
                        client,
                        sample_contract().id(),
                        SubscriptionKind::MarketDepth,
                        sample_time(),
                    ))
                    .await
                    .unwrap();
            }

            let client = stub_client();
            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider.restore_subscriptions().await.unwrap();

            assert_eq!(client.depth_subscription_count(), 1);

            for client in [CLIENT, OTHER_CLIENT] {
                provider
                    .depth(sample_contract().id(), client)
                    .await
                    .unwrap();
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
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscribe(other, CLIENT).await,
                Err(MarketDepthError::SubscriptionLimitReached(1)),
            );
            assert_eq!(client.depth_subscription_count(), 1);
            assert!(!provider.is_subscribed(other, CLIENT).await);
            assert!(
                TursoSubscriptionStore::new(database)
                    .list(SubscriptionKind::MarketDepth)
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
                provider.subscribe(sample_contract().id(), CLIENT).await,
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
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .subscribe(sample_contract().id(), CLIENT)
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
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider.subscribe(other, CLIENT).await.unwrap();

            assert!(provider.is_subscribed(other, CLIENT).await);
        }

        #[tokio::test]
        async fn release_slot_on_stream_error() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .into(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(other, CLIENT).await.unwrap();

            assert!(provider.is_subscribed(other, CLIENT).await);
        }

        #[tokio::test]
        async fn release_slot_on_failed_client_subscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_subscription(Err(ExternalBrokerClientError::new(
                        "no entitlement",
                    )))
                    .into(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::Client(_)),
            ));

            provider.subscribe(other, CLIENT).await.unwrap();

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
            .subscribe(sample_contract().id(), CLIENT)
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
                provider.subscribe(other, CLIENT).await,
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
                provider.depth(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn return_empty_book_when_no_updates() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            yield_now().await;

            let depth = provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();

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

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();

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

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..8 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();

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

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15022, 2));
            assert_eq!(depth.asks()[0].size(), 175);
        }

        #[tokio::test]
        async fn rebuild_book_after_reset() {
            let time = sample_time();
            let later = time + Duration::from_secs(1);
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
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
                    )])
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();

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

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                provider.depth(sample_contract().id(), CLIENT).await,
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

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            for _ in 0..3 {
                assert!(matches!(
                    provider.depth(sample_contract().id(), CLIENT).await,
                    Err(MarketDepthError::Client(_)),
                ));
            }
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_stream_error() {
            let (provider, transient_job_processor) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id(), CLIENT).await,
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
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .close_streams_after_items()
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id(), CLIENT).await,
                Err(MarketDepthError::Client(_)),
            ));

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            provider
                .depth(sample_contract().id(), CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn report_unsubscribed_after_stream_error() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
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
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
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
                    .enqueue_depth_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider.subscribe(healthy, CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions(CLIENT).await, vec![healthy]);
        }

        #[tokio::test]
        async fn report_subscribed_after_recovery() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }
    }

    mod is_subscribed {
        use super::*;

        #[tokio::test]
        async fn return_false_initially() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn return_true_after_subscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert!(!provider.is_subscribed(ContractId::new(999), CLIENT).await);
        }

        #[tokio::test]
        async fn return_false_after_unsubscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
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
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(provider.subscriptions(CLIENT).await, vec![]);
        }

        #[tokio::test]
        async fn list_after_subscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscriptions(CLIENT).await,
                vec![sample_contract().id()]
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
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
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
        async fn drop_subscription_on_unsubscribe() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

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
                TransientJobProcessor::new().into(),
            )
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );
            provider.restore_subscriptions().await.unwrap();

            assert!(provider.is_subscribed(sample_contract().id(), CLIENT).await);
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
                        SubscriptionKind::MarketDepth,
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

            assert_eq!(client.depth_subscription_count(), 2);
            assert!(provider.is_subscribed(ids[2], CLIENT).await);
            assert!(provider.is_subscribed(ids[1], CLIENT).await);
            assert!(!provider.is_subscribed(ids[0], CLIENT).await);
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
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .iter()
                    .all(|subscription| subscription.contract_id() != ids[0])
            );
        }

        #[tokio::test]
        async fn ignore_other_subscription_kinds_on_restore() {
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

            assert!(!provider.is_subscribed(sample_contract().id(), CLIENT).await);
        }

        #[tokio::test]
        async fn keep_other_subscription_kinds_on_unsubscribe() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            store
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

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            let remaining = store.list(SubscriptionKind::MarketData).await.unwrap();

            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].kind(), SubscriptionKind::MarketData);
        }
    }
}
