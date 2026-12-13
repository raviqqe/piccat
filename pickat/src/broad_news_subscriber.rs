//! A broad news subscriber.

mod error;

pub use self::error::BroadNewsSubscriptionError;
use crate::{external_broker_client::ExternalBrokerClient, news_store::NewsStore};
use alloc::sync::Arc;
use core::future::pending;
use futures::StreamExt;

/// A broad news subscriber.
pub struct BroadNewsSubscriber {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    news_store: Arc<dyn NewsStore + Send + Sync>,
}

impl BroadNewsSubscriber {
    /// Creates a broad news subscriber.
    pub const fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        news_store: Arc<dyn NewsStore + Send + Sync>,
    ) -> Self {
        Self { client, news_store }
    }

    /// Runs a loop.
    pub async fn run(self) -> Result<(), BroadNewsSubscriptionError> {
        let Some(mut stream) = self.client.subscribe_news().await? else {
            return pending().await;
        };

        while let Some(article) = stream.next().await.transpose()? {
            self.news_store.create(&article).await?;
        }

        Err(BroadNewsSubscriptionError::StreamEnded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoNewsStore,
        external_broker_client::{ExternalBrokerClientError, StubExternalBrokerClient},
        store::turso::create_test_database,
    };
    use chrono::{DateTime, Utc};
    use core::time::Duration;
    use pickat_core::{ClockTimer, NewsArticle};
    use tokio::time::timeout;

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_article(headline: &str) -> NewsArticle {
        NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
    }

    fn stub_client() -> StubExternalBrokerClient {
        StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
    }

    async fn create_subscriber(
        client: Arc<StubExternalBrokerClient>,
    ) -> (BroadNewsSubscriber, Arc<TursoNewsStore>) {
        let news_store = Arc::new(TursoNewsStore::new(
            create_test_database().await,
            Arc::new(ClockTimer::new()),
        ));

        (
            BroadNewsSubscriber::new(client, news_store.clone()),
            news_store,
        )
    }

    #[tokio::test]
    async fn persist_received_articles() {
        let (subscriber, news_store) = create_subscriber(Arc::new(
            stub_client()
                .close_streams_after_items()
                .enqueue_news_articles(vec![sample_article("1"), sample_article("2")]),
        ))
        .await;

        assert_eq!(
            subscriber.run().await,
            Err(BroadNewsSubscriptionError::StreamEnded),
        );

        let articles = news_store.latest(DateTime::<Utc>::MIN_UTC).await.unwrap();

        assert_eq!(articles.len(), 2);
        assert_eq!(articles[0].headline(), "1");
        assert_eq!(articles[1].headline(), "2");
    }

    #[tokio::test]
    async fn subscribe_once() {
        let client = Arc::new(stub_client().close_streams_after_items());
        let (subscriber, _) = create_subscriber(client.clone()).await;

        assert_eq!(
            subscriber.run().await,
            Err(BroadNewsSubscriptionError::StreamEnded),
        );
        assert_eq!(client.news_subscription_count(), 1);
    }

    #[tokio::test]
    async fn surface_subscription_request_error() {
        let (subscriber, _) = create_subscriber(Arc::new(
            stub_client().enqueue_news_subscription(Err(ExternalBrokerClientError::new("denied"))),
        ))
        .await;

        assert_eq!(
            subscriber.run().await,
            Err(BroadNewsSubscriptionError::Client(
                ExternalBrokerClientError::new("denied"),
            )),
        );
    }

    #[tokio::test]
    async fn surface_stream_error() {
        let (subscriber, _) = create_subscriber(Arc::new(
            stub_client()
                .enqueue_news_stream_error(ExternalBrokerClientError::new("stream broken")),
        ))
        .await;

        assert_eq!(
            subscriber.run().await,
            Err(BroadNewsSubscriptionError::Client(
                ExternalBrokerClientError::new("stream broken"),
            )),
        );
    }

    #[tokio::test]
    async fn stay_idle_when_news_disabled() {
        let client = Arc::new(stub_client().skip_news_subscription());
        let (subscriber, _) = create_subscriber(client.clone()).await;

        assert!(
            timeout(Duration::from_millis(100), subscriber.run())
                .await
                .is_err(),
        );
        assert_eq!(client.news_subscription_count(), 0);
    }
}
