//! A contract news provider.

mod error;
mod subscription;

pub use self::error::ContractNewsError;
use self::subscription::NewsSubscription;
use crate::{
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    news_store::NewsStore,
    subscription::{Subscription, SubscriptionKind},
    subscription_store::SubscriptionStore,
};
use alloc::sync::Arc;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use piccat_core::{ContractId, NewsArticle, Timer, TransientJobProcessor};
use scc::{HashMap, hash_map::Entry};
use tokio::{spawn, sync::Semaphore};
use tracing::warn;

const SUBSCRIPTION_STREAM_ENDED_MESSAGE: &str = "subscription stream ended";

/// A contract news provider.
pub struct ContractNewsProvider {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    news_store: Arc<dyn NewsStore + Send + Sync>,
    subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
    subscription_limit: usize,
    subscription_permits: Arc<Semaphore>,
    transient_job_processor: Arc<TransientJobProcessor>,
    timer: Arc<dyn Timer + Send + Sync>,
    subscriptions: Arc<HashMap<ContractId, NewsSubscription>>,
}

impl ContractNewsProvider {
    /// Creates a contract news provider.
    pub fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        news_store: Arc<dyn NewsStore + Send + Sync>,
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
            news_store,
            subscription_store,
            subscription_limit,
            subscription_permits: Arc::new(Semaphore::new(subscription_limit)),
            transient_job_processor,
            timer,
            subscriptions: Default::default(),
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), ContractNewsError> {
        let subscriptions = self
            .subscription_store
            .list(SubscriptionKind::ContractNews)
            .await?;

        if subscriptions.len() > self.subscription_limit {
            warn!(
                limit = self.subscription_limit,
                total = subscriptions.len(),
                "deleting contract news subscriptions beyond the limit",
            );
        }

        for subscription in subscriptions.iter().take(self.subscription_limit) {
            self.start_subscription(subscription).await?;
        }

        for subscription in subscriptions.iter().skip(self.subscription_limit) {
            self.subscription_store
                .delete(subscription.contract_id(), SubscriptionKind::ContractNews)
                .await?;
        }

        Ok(())
    }

    /// Subscribes to news for a contract.
    pub async fn subscribe(&self, contract_id: ContractId) -> Result<(), ContractNewsError> {
        self.start_subscription(&Subscription::new(
            contract_id,
            SubscriptionKind::ContractNews,
            self.timer.now().await,
        ))
        .await
    }

    async fn start_subscription(
        &self,
        subscription: &Subscription,
    ) -> Result<(), ContractNewsError> {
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
            .map_err(|_| ContractNewsError::SubscriptionLimitReached(self.subscription_limit))?;
        let mut stream = self
            .client
            .subscribe_contract_news(&self.contract_store.get(contract_id).await?)
            .await?;

        self.subscription_store.create(subscription).await?;

        let mut occupied = entry.insert_entry(NewsSubscription::new(permit));

        let subscriptions = self.subscriptions.clone();
        let news_store = self.news_store.clone();
        let consumer = spawn(async move {
            let error = loop {
                match stream.next().await {
                    Some(Ok(article)) => {
                        news_store
                            .create_for_contract(contract_id, &article)
                            .await?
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

            Ok::<_, ContractNewsError>(())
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

    /// Unsubscribes from news for a contract.
    // TODO Keep subscriptions that other subscribers still use.
    pub async fn unsubscribe(&self, contract_id: ContractId) -> Result<(), ContractNewsError> {
        let Entry::Occupied(entry) = self.subscriptions.entry_async(contract_id).await else {
            return Err(ContractNewsError::ContractNotSubscribed(contract_id));
        };

        self.subscription_store
            .delete(contract_id, SubscriptionKind::ContractNews)
            .await?;
        drop(entry.remove());

        Ok(())
    }

    /// Returns news articles for a contract.
    pub async fn articles(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, ContractNewsError> {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .error()
                    .cloned()
                    .map_or(Ok(()), |error| Err(ContractNewsError::from(error)))
            })
            .await
            .ok_or(ContractNewsError::ContractNotSubscribed(contract_id))??;

        Ok(self
            .news_store
            .latest_for_contract(contract_id, since)
            .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoNewsStore, TursoSubscriptionStore,
        external_broker_client::StubExternalBrokerClient, store::turso::create_test_database,
    };
    use core::time::Duration;
    use piccat_core::{ClockTimer, Contract, ContractValue, Currency};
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

    fn sample_article(headline: &str) -> NewsArticle {
        NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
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
    ) -> ContractNewsProvider {
        create_provider_with_limit(database, client, transient_job_processor, None)
    }

    fn create_provider_with_limit(
        database: &Database,
        client: Arc<StubExternalBrokerClient>,
        transient_job_processor: Arc<TransientJobProcessor>,
        subscription_limit: Option<usize>,
    ) -> ContractNewsProvider {
        ContractNewsProvider::new(
            client,
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoNewsStore::new(
                database.clone(),
                Arc::new(ClockTimer::new()),
            )),
            Arc::new(TursoSubscriptionStore::new(database.clone())),
            subscription_limit,
            transient_job_processor,
            Arc::new(ClockTimer::new()),
        )
    }

    async fn create_provider_with_contract_news(
        articles: Vec<NewsArticle>,
    ) -> (
        ContractNewsProvider,
        Arc<StubExternalBrokerClient>,
        Arc<TransientJobProcessor>,
    ) {
        let database = create_database_with_sample_contract().await;
        let transient_job_processor = Arc::new(TransientJobProcessor::new());
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_contract_news_articles(articles),
        );

        (
            create_provider(&database, client.clone(), transient_job_processor.clone()),
            client,
            transient_job_processor,
        )
    }

    #[tokio::test]
    async fn reject_query_before_subscription() {
        let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

        assert_eq!(
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await,
            Err(ContractNewsError::ContractNotSubscribed(
                sample_contract().id()
            )),
        );
    }

    #[tokio::test]
    async fn return_empty_buffer_after_subscription() {
        let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

        provider.subscribe(sample_contract().id()).await.unwrap();

        assert!(
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap()
                .is_empty(),
        );
    }

    #[tokio::test]
    async fn buffer_received_articles() {
        let (provider, _, _) =
            create_provider_with_contract_news(vec![sample_article("1"), sample_article("2")])
                .await;

        provider.subscribe(sample_contract().id()).await.unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        let articles = provider
            .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
            .await
            .unwrap();

        assert_eq!(articles.len(), 2);
        assert_eq!(articles[0].headline(), "1");
        assert_eq!(articles[1].headline(), "2");
    }

    #[tokio::test]
    async fn reuse_existing_subscription() {
        let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

        provider.subscribe(sample_contract().id()).await.unwrap();
        provider.subscribe(sample_contract().id()).await.unwrap();

        assert_eq!(client.contract_news_subscription_count(), 1);
    }

    #[tokio::test]
    async fn pass_contract_to_external_broker_client() {
        let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

        provider.subscribe(sample_contract().id()).await.unwrap();

        assert_eq!(client.contract_news_subscribers().await, ["AAPL"]);
    }

    #[tokio::test]
    async fn isolate_articles_from_global_feed() {
        let database = create_database_with_sample_contract().await;
        let news_store = TursoNewsStore::new(database.clone(), Arc::new(ClockTimer::new()));
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_contract_news_articles(vec![sample_article("scoped")]),
        );
        let provider = create_provider(&database, client, Arc::new(TransientJobProcessor::new()));

        provider.subscribe(sample_contract().id()).await.unwrap();

        for _ in 0..8 {
            yield_now().await;
        }

        assert!(
            news_store
                .latest(DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap()
                .is_empty(),
        );
        assert_eq!(
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap()
                .iter()
                .map(NewsArticle::headline)
                .collect::<Vec<_>>(),
            ["scoped"],
        );
    }

    #[tokio::test]
    async fn surface_subscription_request_error() {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_contract_news_subscription(Err(ExternalBrokerClientError::new("denied"))),
        );
        let provider = create_provider(&database, client, Arc::new(TransientJobProcessor::new()));

        assert!(matches!(
            provider.subscribe(sample_contract().id()).await,
            Err(ContractNewsError::Client(_)),
        ));
    }

    #[tokio::test]
    async fn surface_stream_error_on_query() {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                    "stream broken",
                )),
        );
        let provider = create_provider(&database, client, Arc::new(TransientJobProcessor::new()));

        provider.subscribe(sample_contract().id()).await.unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await,
            Err(ContractNewsError::Client(_)),
        ));
    }

    #[tokio::test]
    async fn recover_via_resubscribe_after_stream_error() {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                    "stream broken",
                )),
        );
        let provider = create_provider(&database, client, Arc::new(TransientJobProcessor::new()));

        provider.subscribe(sample_contract().id()).await.unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await,
            Err(ContractNewsError::Client(_)),
        ));

        provider.subscribe(sample_contract().id()).await.unwrap();

        assert!(
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap()
                .is_empty(),
        );
    }

    #[tokio::test]
    async fn keep_transient_job_processor_running_after_stream_error() {
        let database = create_database_with_sample_contract().await;
        let transient_job_processor = Arc::new(TransientJobProcessor::new());
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                    "stream broken",
                )),
        );
        let provider = create_provider(&database, client, transient_job_processor.clone());

        provider.subscribe(sample_contract().id()).await.unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await,
            Err(ContractNewsError::Client(_)),
        ));
        assert!(
            timeout(Duration::from_millis(50), transient_job_processor.run())
                .await
                .is_err(),
        );
    }

    mod unsubscribe {
        use super::*;

        #[tokio::test]
        async fn fail_for_unknown_contract() {
            let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

            assert_eq!(
                provider.unsubscribe(sample_contract().id()).await,
                Err(ContractNewsError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_article_query_after_unsubscription() {
            let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider
                    .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await,
                Err(ContractNewsError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_second_unsubscription() {
            let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider.unsubscribe(sample_contract().id()).await,
                Err(ContractNewsError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscription() {
            let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

            provider.subscribe(sample_contract().id()).await.unwrap();
            provider.unsubscribe(sample_contract().id()).await.unwrap();
            provider.subscribe(sample_contract().id()).await.unwrap();

            assert_eq!(client.contract_news_subscription_count(), 2);
            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn unsubscribe_after_stream_error() {
            let database = create_database_with_sample_contract().await;
            let client = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                        "stream broken",
                    )),
            );
            let provider =
                create_provider(&database, client, Arc::new(TransientJobProcessor::new()));

            provider.subscribe(sample_contract().id()).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.unsubscribe(sample_contract().id()).await.unwrap();

            assert_eq!(
                provider
                    .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await,
                Err(ContractNewsError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        mod concurrency {
            use super::*;
            use crate::subscription_store::{PausedSubscriptionStore, SubscriptionStoreOperation};

            async fn create_provider_with_paused_store(
                operation: SubscriptionStoreOperation,
            ) -> (Arc<ContractNewsProvider>, Arc<PausedSubscriptionStore>) {
                let database = create_database_with_sample_contract().await;
                let store = Arc::new(PausedSubscriptionStore::new(
                    TursoSubscriptionStore::new(database.clone()),
                    operation,
                ));

                (
                    Arc::new(ContractNewsProvider::new(
                        stub_client(),
                        Arc::new(TursoContractStore::new(database.clone())),
                        Arc::new(TursoNewsStore::new(database, Arc::new(ClockTimer::new()))),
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

                provider
                    .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                    .await
                    .unwrap();
                assert!(
                    store
                        .get(sample_contract().id(), SubscriptionKind::ContractNews)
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

                assert_eq!(
                    provider
                        .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                        .await,
                    Err(ContractNewsError::ContractNotSubscribed(
                        sample_contract().id()
                    )),
                );
                assert!(
                    store
                        .get(sample_contract().id(), SubscriptionKind::ContractNews)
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
                Err(ContractNewsError::SubscriptionLimitReached(1)),
            );
            assert_eq!(client.contract_news_subscription_count(), 1);
            assert_eq!(
                provider
                    .articles(other.id(), DateTime::<Utc>::MIN_UTC)
                    .await,
                Err(ContractNewsError::ContractNotSubscribed(other.id())),
            );
            assert!(
                TursoSubscriptionStore::new(database)
                    .get(other.id(), SubscriptionKind::ContractNews)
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
                Err(ContractNewsError::SubscriptionLimitReached(0)),
            );
            assert_eq!(client.contract_news_subscription_count(), 0);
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

            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();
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

            provider
                .articles(other.id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn release_slot_on_stream_error() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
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

            provider
                .articles(other.id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn release_slot_on_failed_client_subscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                Arc::new(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_contract_news_subscription(Err(ExternalBrokerClientError::new(
                            "no entitlement",
                        ))),
                ),
                Arc::new(TransientJobProcessor::new()),
                Some(1),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id()).await,
                Err(ContractNewsError::Client(_)),
            ));

            provider.subscribe(other.id()).await.unwrap();

            provider
                .articles(other.id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();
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
                Err(ContractNewsError::SubscriptionLimitReached(1)),
            );
        }
    }

    mod persistence {
        use super::*;

        #[tokio::test]
        async fn persist_contract_news_subscription() {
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
                    .list(SubscriptionKind::ContractNews)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }

        #[tokio::test]
        async fn delete_contract_news_subscription_on_unsubscription() {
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
                    .list(SubscriptionKind::ContractNews)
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
        async fn restore_contract_news_subscription_across_restart() {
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

            provider
                .articles(sample_contract().id(), DateTime::<Utc>::MIN_UTC)
                .await
                .unwrap();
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
                        SubscriptionKind::ContractNews,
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

            assert_eq!(client.contract_news_subscription_count(), 2);
            assert_eq!(client.contract_news_subscribers().await, ["GOOG", "MSFT"]);
            assert_eq!(
                subscription_store
                    .list(SubscriptionKind::ContractNews)
                    .await
                    .unwrap()
                    .len(),
                2,
            );
            assert!(
                subscription_store
                    .get(ids[0], SubscriptionKind::ContractNews)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }
}
