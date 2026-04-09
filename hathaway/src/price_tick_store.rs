//! A price tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakePriceTickStore;
pub use self::postgres::PostgresPriceTickStore;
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
