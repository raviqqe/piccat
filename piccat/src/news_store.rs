//! A news store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresNewsStore;
pub use self::turso::TursoNewsStore;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use piccat_core::{ContractId, NewsArticle, store::StoreError};

/// A news store.
#[async_trait]
pub trait NewsStore {
    /// Persists a news article from the broad tape.
    async fn create(&self, article: &NewsArticle) -> Result<(), StoreError>;

    /// Persists a news article for a contract.
    async fn create_for_contract(
        &self,
        contract_id: ContractId,
        article: &NewsArticle,
    ) -> Result<(), StoreError>;

    /// Returns the latest news articles from the broad tape.
    async fn latest(&self, since: DateTime<Utc>) -> Result<Vec<NewsArticle>, StoreError>;

    /// Returns the latest news articles for a contract.
    async fn latest_for_contract(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, StoreError>;
}
