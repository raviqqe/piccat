//! A price tick store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresPriceTickStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoPriceTickStore;
use async_trait::async_trait;
use jiff::Timestamp;
use piccat_core::{ContractId, Tick, TickType, store::StoreError};
use rust_decimal::Decimal;

/// A price tick store.
#[async_trait]
pub trait PriceTickStore {
    /// Persists price ticks.
    async fn create(
        &self,
        contract_id: ContractId,
        ticks: &[Tick<Decimal>],
    ) -> Result<(), StoreError>;

    /// Returns the latest ticks.
    async fn latest(
        &self,
        contract_id: ContractId,
        since: Timestamp,
    ) -> Result<Vec<Tick<Decimal>>, StoreError>;

    /// Returns a tick history.
    async fn history(
        &self,
        contract_id: ContractId,
        since: Timestamp,
        types: &[TickType],
    ) -> Result<Vec<Tick<Decimal>>, StoreError>;
}
