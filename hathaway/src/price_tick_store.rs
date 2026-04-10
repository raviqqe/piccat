//! A price tick store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresPriceTickStore;
pub use self::turso::TursoPriceTickStore;
use crate::{ContractId, Tick, store::StoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};

/// A store for price ticks.
#[async_trait]
pub trait PriceTickStore {
    /// Persists a price tick.
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError>;

    /// Returns the latest ticks.
    async fn latest(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<Tick>, StoreError>;
}
