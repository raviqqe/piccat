//! A contract news provider.

mod error;

pub use self::error::ContractNewsError;
use crate::{
    ClientId,
    contract_lock_set::ContractLockSet,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    news_store::NewsStore,
    shared_subscription::{SharedSubscription, SubscriptionStream},
    subscription::{Subscription, SubscriptionKind},
    subscription_store::SubscriptionStore,
};
use alloc::sync::Arc;
use futures::StreamExt;
use jiff::Timestamp;
use piccat_core::{ContractId, NewsArticle, Timer, TransientJobProcessor};
use scc::HashMap;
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
    subscription_locks: ContractLockSet,
    subscriptions: Arc<HashMap<ContractId, SharedSubscription<()>>>,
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
            subscription_permits: Semaphore::new(subscription_limit).into(),
            transient_job_processor,
            timer,
            subscription_locks: Default::default(),
            subscriptions: Default::default(),
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), ContractNewsError> {
        for subscription in &self
            .subscription_store
            .list(SubscriptionKind::ContractNews)
            .await?
        {
            match self.start_subscription(subscription).await {
                Err(ContractNewsError::SubscriptionLimitReached(limit)) => {
                    warn!(
                        limit,
                        client = %subscription.client(),
                        contract = %subscription.contract_id(),
                        "deleting contract news subscription beyond the limit",
                    );

                    self.subscription_store
                        .delete(
                            subscription.contract_id(),
                            SubscriptionKind::ContractNews,
                            subscription.client(),
                        )
                        .await?;
                }
                result => result?,
            }
        }

        Ok(())
    }

    /// Subscribes to news for a contract.
    pub async fn subscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), ContractNewsError> {
        self.start_subscription(&Subscription::new(
            client,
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
                    SubscriptionKind::ContractNews,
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
            .map_err(|_| ContractNewsError::SubscriptionLimitReached(self.subscription_limit))?;
        let mut stream = self
            .client
            .subscribe_contract_news(&self.contract_store.get(contract_id).await?)
            .await?;

        self.subscription_store.create(subscription).await?;

        // Keep the entry until the end so that a failure of the stream waits for its clients.
        let mut entry = self
            .subscriptions
            .entry_async(contract_id)
            .await
            .or_default();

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
                .update_async(&contract_id, |_, subscription| subscription.fail(&error))
                .await;

            Ok::<_, ContractNewsError>(())
        });

        entry.get_mut().set_stream(SubscriptionStream::new(
            (),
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

    /// Unsubscribes from news for a contract.
    pub async fn unsubscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), ContractNewsError> {
        let _lock = self.subscription_locks.lock(contract_id).await;

        if !self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.has_client(client)
            })
            .await
            .unwrap_or(false)
        {
            return Err(ContractNewsError::ContractNotSubscribed(contract_id));
        }

        self.subscription_store
            .delete(contract_id, SubscriptionKind::ContractNews, client)
            .await?;
        self.subscriptions
            .remove_if_async(&contract_id, |subscription| {
                subscription.remove_client(client);
                subscription.is_empty()
            })
            .await;

        Ok(())
    }

    /// Returns news articles for a contract.
    pub async fn articles(
        &self,
        contract_id: ContractId,
        since: Timestamp,
        client: ClientId,
    ) -> Result<Vec<NewsArticle>, ContractNewsError> {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .client_stream(client)
                    .map(|result| result.map(|_| ()))
            })
            .await
            .flatten()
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
        external_broker_client::StubExternalBrokerClient,
        store::turso::create_test_database,
        test::{CLIENT, OTHER_CLIENT, sample_contract, sample_time},
    };
    use core::time::Duration;
    use piccat_core::{ClockTimer, ContractValue, Currency};
    use tokio::{task::yield_now, time::timeout};
    use turso::Database;

    fn sample_article(headline: &str) -> NewsArticle {
        NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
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
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                .await,
            Err(ContractNewsError::ContractNotSubscribed(
                sample_contract().id()
            )),
        );
    }

    #[tokio::test]
    async fn return_empty_buffer_after_subscription() {
        let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        assert!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        let articles = provider
            .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
            .await
            .unwrap();

        assert_eq!(articles.len(), 2);
        assert_eq!(articles[0].headline(), "1");
        assert_eq!(articles[1].headline(), "2");
    }

    #[tokio::test]
    async fn reuse_existing_subscription() {
        let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();
        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        assert_eq!(client.contract_news_subscription_count(), 1);
    }

    #[tokio::test]
    async fn pass_contract_to_external_broker_client() {
        let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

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
        let provider = create_provider(&database, client, TransientJobProcessor::new().into());

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        for _ in 0..8 {
            yield_now().await;
        }

        assert!(news_store.latest(Timestamp::MIN).await.unwrap().is_empty());
        assert_eq!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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
        let provider = create_provider(&database, client, TransientJobProcessor::new().into());

        assert!(matches!(
            provider.subscribe(sample_contract().id(), CLIENT).await,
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
        let provider = create_provider(&database, client, TransientJobProcessor::new().into());

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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
        let provider = create_provider(&database, client, TransientJobProcessor::new().into());

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                .await,
            Err(ContractNewsError::Client(_)),
        ));

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        assert!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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

        provider
            .subscribe(sample_contract().id(), CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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
                provider.unsubscribe(sample_contract().id(), CLIENT).await,
                Err(ContractNewsError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_article_query_after_unsubscription() {
            let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                    .await,
                Err(ContractNewsError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn fail_second_unsubscription() {
            let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.unsubscribe(sample_contract().id(), CLIENT).await,
                Err(ContractNewsError::ContractNotSubscribed(
                    sample_contract().id()
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscription() {
            let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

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

            assert_eq!(client.contract_news_subscription_count(), 2);
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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
            let provider = create_provider(&database, client, TransientJobProcessor::new().into());

            provider
                .subscribe(sample_contract().id(), CLIENT)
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
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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
            ) -> (
                Arc<ContractNewsProvider>,
                Arc<PausedSubscriptionStore>,
                Database,
            ) {
                let database = create_database_with_sample_contract().await;
                let store = Arc::new(PausedSubscriptionStore::new(
                    TursoSubscriptionStore::new(database.clone()),
                    operation,
                ));

                (
                    ContractNewsProvider::new(
                        stub_client(),
                        Arc::new(TursoContractStore::new(database.clone())),
                        Arc::new(TursoNewsStore::new(
                            database.clone(),
                            Arc::new(ClockTimer::new()),
                        )),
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
                    .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                    .await
                    .unwrap();
                assert_eq!(
                    store
                        .list(SubscriptionKind::ContractNews)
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

                assert_eq!(
                    provider
                        .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                        .await,
                    Err(ContractNewsError::ContractNotSubscribed(
                        sample_contract().id()
                    )),
                );
                assert!(
                    store
                        .list(SubscriptionKind::ContractNews)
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
                    for id in ids {
                        provider.articles(id, Timestamp::MIN, CLIENT).await.unwrap();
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
        ) -> ContractNewsProvider {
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
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                    .await,
                Err(ContractNewsError::ContractNotSubscribed(id)),
            );
            provider
                .articles(sample_contract().id(), Timestamp::MIN, OTHER_CLIENT)
                .await
                .unwrap();

            provider.subscribe(id, CLIENT).await.unwrap();

            assert_eq!(client.contract_news_subscription_count(), 1);

            for client in [CLIENT, OTHER_CLIENT] {
                provider.unsubscribe(id, client).await.unwrap();
            }

            provider.subscribe(id, CLIENT).await.unwrap();

            assert_eq!(client.contract_news_subscription_count(), 2);
        }

        #[tokio::test]
        async fn hide_subscription_of_other_client() {
            let provider = create_provider_with_limited_client(stub_client()).await;
            let id = sample_contract().id();

            provider.subscribe(id, CLIENT).await.unwrap();

            assert_eq!(
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, OTHER_CLIENT)
                    .await,
                Err(ContractNewsError::ContractNotSubscribed(id)),
            );
            assert_eq!(
                provider.unsubscribe(id, OTHER_CLIENT).await,
                Err(ContractNewsError::ContractNotSubscribed(id)),
            );
            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn keep_error_on_resubscription_of_other_client() {
            let client = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                        "stream broken",
                    )),
            );
            let provider = create_provider_with_limited_client(client.clone()).await;
            let id = sample_contract().id();

            provider.subscribe(id, CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(id, OTHER_CLIENT).await.unwrap();

            provider
                .articles(sample_contract().id(), Timestamp::MIN, OTHER_CLIENT)
                .await
                .unwrap();
            assert_eq!(
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                    .await,
                Err(ContractNewsError::Client(ExternalBrokerClientError::new(
                    "stream broken"
                ))),
            );

            provider.subscribe(id, CLIENT).await.unwrap();

            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
                .await
                .unwrap();
            assert_eq!(client.contract_news_subscription_count(), 2);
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
                        SubscriptionKind::ContractNews,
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

            assert_eq!(client.contract_news_subscription_count(), 1);

            for client in [CLIENT, OTHER_CLIENT] {
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, client)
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
                Err(ContractNewsError::SubscriptionLimitReached(1)),
            );
            assert_eq!(client.contract_news_subscription_count(), 1);
            assert_eq!(
                provider.articles(other, Timestamp::MIN, CLIENT).await,
                Err(ContractNewsError::ContractNotSubscribed(other)),
            );
            assert!(
                TursoSubscriptionStore::new(database)
                    .list(SubscriptionKind::ContractNews)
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

            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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

            provider
                .articles(other, Timestamp::MIN, CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn release_slot_on_stream_error() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_contract_news_stream_error(ExternalBrokerClientError::new(
                        "stream broken",
                    ))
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

            provider
                .articles(other, Timestamp::MIN, CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn release_slot_on_failed_client_subscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_contract_news_subscription(Err(ExternalBrokerClientError::new(
                        "no entitlement",
                    )))
                    .into(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id(), CLIENT).await,
                Err(ContractNewsError::Client(_)),
            ));

            provider.subscribe(other, CLIENT).await.unwrap();

            provider
                .articles(other, Timestamp::MIN, CLIENT)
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
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), CLIENT)
                .await
                .unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::ContractNews)
                    .await
                    .unwrap()
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn delete_contract_news_subscription_on_unsubscription() {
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

            provider
                .articles(sample_contract().id(), Timestamp::MIN, CLIENT)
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
                    .unwrap();
                subscription_store
                    .create(&Subscription::new(
                        CLIENT,
                        id,
                        SubscriptionKind::ContractNews,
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
                    .list(SubscriptionKind::ContractNews)
                    .await
                    .unwrap()
                    .iter()
                    .all(|subscription| subscription.contract_id() != ids[0])
            );
        }
    }
}
