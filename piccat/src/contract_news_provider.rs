//! A contract news provider.

mod error;

pub use self::error::ContractNewsError;
use crate::{
    ClientId,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    news_store::NewsStore,
    subscription::SubscriptionKind,
    subscription_manager::{SubscriptionManager, SubscriptionSlot},
    subscription_store::SubscriptionStore,
};
use alloc::sync::Arc;
use futures::StreamExt;
use jiff::Timestamp;
use piccat_core::{ContractId, NewsArticle, Timer, TransientJobProcessor};

const SUBSCRIPTION_STREAM_ENDED_MESSAGE: &str = "subscription stream ended";

/// A contract news provider.
pub struct ContractNewsProvider {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    news_store: Arc<dyn NewsStore + Send + Sync>,
    subscription_manager: Arc<SubscriptionManager<()>>,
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
        Self {
            client,
            contract_store,
            news_store,
            subscription_manager: SubscriptionManager::new(
                SubscriptionKind::ContractNews,
                subscription_limit,
                subscription_store,
                transient_job_processor,
                timer,
            )
            .into(),
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), ContractNewsError> {
        self.subscription_manager
            .restore(async |slot| self.start_subscription(slot).await)
            .await
    }

    /// Subscribes to news for a contract.
    pub async fn subscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), ContractNewsError> {
        if let Some(slot) = self.subscription_manager.join(contract_id, client).await? {
            self.start_subscription(slot).await?;
        }

        Ok(())
    }

    async fn start_subscription(
        &self,
        slot: SubscriptionSlot<()>,
    ) -> Result<(), ContractNewsError> {
        let contract_id = slot.contract_id();
        let mut stream = self
            .client
            .subscribe_contract_news(&self.contract_store.get(contract_id).await?)
            .await?;
        let news_store = self.news_store.clone();

        slot.start((), async move {
            loop {
                match stream.next().await {
                    Some(Ok(article)) => {
                        news_store
                            .create_for_contract(contract_id, &article)
                            .await?
                    }
                    Some(Err(error)) => return Ok::<_, ContractNewsError>(error),
                    None => {
                        return Ok(ExternalBrokerClientError::new(
                            SUBSCRIPTION_STREAM_ENDED_MESSAGE,
                        ));
                    }
                }
            }
        })
        .await?;

        Ok(())
    }

    /// Unsubscribes from news for a contract.
    pub async fn unsubscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), ContractNewsError> {
        Ok(self.subscription_manager.leave(contract_id, client).await?)
    }

    /// Returns news articles for a contract.
    pub async fn articles(
        &self,
        contract_id: ContractId,
        since: Timestamp,
        client: ClientId,
    ) -> Result<Vec<NewsArticle>, ContractNewsError> {
        self.subscription_manager
            .read(contract_id, client, |_| ())
            .await?;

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
        subscription_manager::SubscriptionManagerError,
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
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
                .await,
            Err(ContractNewsError::SubscriptionManager(
                SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
            )),
        );
    }

    #[tokio::test]
    async fn return_empty_buffer_after_subscription() {
        let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

        provider
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        assert!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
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
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        let articles = provider
            .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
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
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();
        provider
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        assert_eq!(client.contract_news_subscription_count(), 1);
    }

    #[tokio::test]
    async fn pass_contract_to_external_broker_client() {
        let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

        provider
            .subscribe(sample_contract().id(), *CLIENT)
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
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        for _ in 0..8 {
            yield_now().await;
        }

        assert!(news_store.latest(Timestamp::MIN).await.unwrap().is_empty());
        assert_eq!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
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
            provider.subscribe(sample_contract().id(), *CLIENT).await,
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
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
                .await,
            Err(ContractNewsError::SubscriptionManager(
                SubscriptionManagerError::Client(_)
            )),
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
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
                .await,
            Err(ContractNewsError::SubscriptionManager(
                SubscriptionManagerError::Client(_)
            )),
        ));

        provider
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        assert!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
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
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

        for _ in 0..4 {
            yield_now().await;
        }

        assert!(matches!(
            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
                .await,
            Err(ContractNewsError::SubscriptionManager(
                SubscriptionManagerError::Client(_)
            )),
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
                provider.unsubscribe(sample_contract().id(), *CLIENT).await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
                )),
            );
        }

        #[tokio::test]
        async fn fail_article_query_after_unsubscription() {
            let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
                    .await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
                )),
            );
        }

        #[tokio::test]
        async fn fail_second_unsubscription() {
            let (provider, _, _) = create_provider_with_contract_news(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.unsubscribe(sample_contract().id(), *CLIENT).await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscription() {
            let (provider, client, _) = create_provider_with_contract_news(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(client.contract_news_subscription_count(), 2);
            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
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
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider
                .unsubscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider
                    .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
                    .await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
                )),
            );
        }
    }

    mod clients {
        use super::*;

        #[tokio::test]
        async fn hide_articles_of_other_client() {
            let provider = create_provider(
                &create_database_with_sample_contract().await,
                stub_client(),
                TransientJobProcessor::new().into(),
            );
            let id = sample_contract().id();

            provider.subscribe(id, *CLIENT).await.unwrap();

            assert_eq!(
                provider.articles(id, Timestamp::MIN, *OTHER_CLIENT).await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(id)
                )),
            );
            assert_eq!(
                provider.unsubscribe(id, *OTHER_CLIENT).await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(id)
                )),
            );
            provider
                .articles(id, Timestamp::MIN, *CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn share_articles() {
            let client = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_contract_news_articles(vec![sample_article("foo")]),
            );
            let provider = create_provider(
                &create_database_with_sample_contract().await,
                client.clone(),
                TransientJobProcessor::new().into(),
            );
            let id = sample_contract().id();

            provider.subscribe(id, *CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(id, *OTHER_CLIENT).await.unwrap();

            assert_eq!(client.contract_news_subscription_count(), 1);

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert_eq!(
                    provider
                        .articles(id, Timestamp::MIN, client)
                        .await
                        .unwrap()
                        .len(),
                    1,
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
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscribe(other, *CLIENT).await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::LimitReached(1)
                )),
            );
            assert_eq!(client.contract_news_subscription_count(), 1);
            assert_eq!(
                provider.articles(other, Timestamp::MIN, *CLIENT).await,
                Err(ContractNewsError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(other)
                )),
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
                provider.subscribe(sample_contract().id(), *CLIENT).await,
                Err(ContractNewsError::Client(_)),
            ));

            provider.subscribe(other, *CLIENT).await.unwrap();

            provider
                .articles(other, Timestamp::MIN, *CLIENT)
                .await
                .unwrap();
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
                .subscribe(sample_contract().id(), *CLIENT)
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
        async fn restore_contract_news_subscription_across_restart() {
            let database = create_database_with_sample_contract().await;
            create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            )
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );
            provider.restore_subscriptions().await.unwrap();

            provider
                .articles(sample_contract().id(), Timestamp::MIN, *CLIENT)
                .await
                .unwrap();
        }
    }
}
