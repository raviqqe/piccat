//! A size tick store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresSizeTickStore;
pub use self::turso::TursoSizeTickStore;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use piccat_core::{ContractId, Tick, TickType, store::StoreError};

/// A size tick store.
#[async_trait]
pub trait SizeTickStore {
    /// Persists size ticks.
    async fn create(&self, contract_id: ContractId, ticks: &[Tick<u64>]) -> Result<(), StoreError>;

    /// Returns the latest ticks.
    async fn latest(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<Tick<u64>>, StoreError>;

    /// Returns a tick history.
    async fn history(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
        types: &[TickType],
    ) -> Result<Vec<Tick<u64>>, StoreError>;
}
