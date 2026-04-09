//! A size tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakeSizeTickStore;
pub use self::postgres::PostgresSizeTickStore;
use crate::{ContractId, Tick, store::StoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};

/// A store for size ticks.
#[async_trait]
pub trait SizeTickStore {
    /// Persists a size tick.
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError>;

    /// Returns the latest ticks.
    async fn latest(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<Tick>, StoreError>;
}
