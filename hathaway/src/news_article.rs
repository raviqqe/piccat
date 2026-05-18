//! A news article.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A news article.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NewsArticle {
    provider: String,
    article_id: String,
    headline: String,
    body: String,
    time: DateTime<Utc>,
}

impl NewsArticle {
    /// Creates a news article.
    pub const fn new(
        provider: String,
        article_id: String,
        headline: String,
        body: String,
        time: DateTime<Utc>,
    ) -> Self {
        Self {
            provider,
            article_id,
            headline,
            body,
            time,
        }
    }

    /// Returns a provider.
    pub fn provider(&self) -> &str {
        &self.provider
    }

    /// Returns an ID.
    pub fn article_id(&self) -> &str {
        &self.article_id
    }

    /// Returns a headline.
    pub fn headline(&self) -> &str {
        &self.headline
    }

    /// Returns a body.
    pub fn body(&self) -> &str {
        &self.body
    }

    /// Returns a time.
    pub const fn time(&self) -> DateTime<Utc> {
        self.time
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn sample_time() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap()
    }

    #[test]
    fn serialize_article() {
        assert_eq!(
            serde_json::to_value(NewsArticle::new(
                "DJ-N".into(),
                "DJ-N$1".into(),
                "Headline".into(),
                "Body".into(),
                sample_time(),
            ))
            .unwrap(),
            serde_json::json!({
                "provider": "DJ-N",
                "article_id": "DJ-N$1",
                "headline": "Headline",
                "body": "Body",
                "time": "2025-01-15T16:00:00Z",
            }),
        );
    }
}
