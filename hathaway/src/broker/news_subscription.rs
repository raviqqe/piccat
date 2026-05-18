use crate::{NewsArticle, broker_client::BrokerClientError};
use alloc::collections::VecDeque;
use tokio::task::AbortHandle;

// TODO Persist news articles.
pub struct NewsSubscription {
    capacity: usize,
    articles: VecDeque<NewsArticle>,
    handle: Option<AbortHandle>,
    error: Option<BrokerClientError>,
}

impl NewsSubscription {
    pub const fn new(capacity: usize) -> Self {
        Self {
            capacity,
            articles: VecDeque::new(),
            handle: None,
            error: None,
        }
    }

    pub fn articles(&self) -> impl Iterator<Item = &NewsArticle> {
        self.articles.iter()
    }

    pub fn push(&mut self, article: NewsArticle) {
        if self.articles.len() == self.capacity {
            self.articles.pop_front();
        }

        self.articles.push_back(article);
    }

    pub const fn error(&self) -> Option<&BrokerClientError> {
        self.error.as_ref()
    }

    pub fn set_handle(&mut self, handle: AbortHandle) {
        self.handle = Some(handle);
    }

    pub fn set_error(&mut self, error: BrokerClientError) {
        self.error = Some(error);
    }

    #[cfg(test)]
    pub fn is_finished(&self) -> bool {
        self.handle.as_ref().is_some_and(AbortHandle::is_finished)
    }
}

impl Drop for NewsSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn sample_article(article_id: &str) -> NewsArticle {
        NewsArticle::new(
            "BZ".into(),
            article_id.into(),
            "Headline".into(),
            "Body".into(),
            Utc::now(),
        )
    }

    #[test]
    fn evict_oldest_when_full() {
        let mut subscription = NewsSubscription::new(2);

        subscription.push(sample_article("1"));
        subscription.push(sample_article("2"));
        subscription.push(sample_article("3"));

        assert_eq!(
            subscription
                .articles()
                .map(NewsArticle::article_id)
                .collect::<Vec<_>>(),
            vec!["2", "3"],
        );
    }

    #[test]
    fn return_no_error_initially() {
        assert!(NewsSubscription::new(1).error().is_none());
    }

    #[test]
    fn surface_error_once_set() {
        let mut subscription = NewsSubscription::new(1);

        subscription.set_error(BrokerClientError::new("broken"));

        assert_eq!(
            subscription.error(),
            Some(&BrokerClientError::new("broken")),
        );
    }
}
