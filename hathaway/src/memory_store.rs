//! A memory store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresMemoryStore;
pub use self::turso::TursoMemoryStore;
use crate::{Memory, store::StoreError};
use async_trait::async_trait;

/// A memory store.
#[async_trait]
pub trait MemoryStore {
    /// Creates or updates a memory.
    async fn create(&self, key: &str, value: &str) -> Result<(), StoreError>;

    /// Lists memories.
    async fn list(&self, limit: usize) -> Result<Vec<Memory>, StoreError>;

    /// Lists memory keys.
    async fn keys(&self) -> Result<Vec<String>, StoreError>;

    /// Returns a memory by key.
    async fn get(&self, key: &str) -> Result<Option<Memory>, StoreError>;

    /// Deletes a memory.
    async fn delete(&self, key: &str) -> Result<(), StoreError>;
}
