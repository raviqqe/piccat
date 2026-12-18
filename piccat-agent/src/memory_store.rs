//! A memory store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresMemoryStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoMemoryStore;
use crate::{Memory, MemoryKey};
use async_trait::async_trait;
use jiff::Timestamp;
use piccat_core::store::StoreError;

/// A memory store.
#[async_trait]
pub trait MemoryStore {
    /// Creates or updates a memory.
    async fn create(&self, agent: &str, key: &str, value: &str) -> Result<(), StoreError>;

    /// Lists memories created or updated at or after a given time.
    async fn list(
        &self,
        agent: &str,
        since: Timestamp,
        limit: usize,
    ) -> Result<Vec<Memory>, StoreError>;

    /// Lists memory keys.
    async fn keys(&self, agent: &str) -> Result<Vec<MemoryKey>, StoreError>;

    /// Returns a memory.
    async fn get(&self, agent: &str, key: &str) -> Result<Option<Memory>, StoreError>;

    /// Deletes a memory.
    async fn delete(&self, agent: &str, key: &str) -> Result<(), StoreError>;
}
