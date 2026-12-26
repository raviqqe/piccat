//! A bar store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresBarStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoBarStore;
use async_trait::async_trait;
use core::time::Duration;
use jiff::Timestamp;
use piccat_core::{Bar, ContractId, store::StoreError};

/// A bar store.
#[async_trait]
pub trait BarStore {
    /// Creates bars atomically.
    async fn create(&self, contract_id: ContractId, bars: &[Bar]) -> Result<(), StoreError>;

    /// Returns the latest bar.
    async fn latest(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Option<Timestamp>,
    ) -> Result<Option<Bar>, StoreError>;

    /// Returns a bar history.
    async fn history(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
    ) -> Result<Vec<Bar>, StoreError>;
}
