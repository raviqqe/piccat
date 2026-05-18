//! A news store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresNewsStore;
pub use self::turso::TursoNewsStore;
use crate::{NewsArticle, store::StoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};

/// A news store.
#[async_trait]
pub trait NewsStore {
    /// Persists a news article.
    async fn create(&self, article: &NewsArticle) -> Result<(), StoreError>;

    /// Returns the latest news articles.
    async fn latest(&self, since: DateTime<Utc>) -> Result<Vec<NewsArticle>, StoreError>;
}
