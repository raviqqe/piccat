//! A size tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakeSizeTickStore;
pub use self::postgres::PostgresSizeTickStore;
use crate::{Tick, trade_store::StoreError};
use async_trait::async_trait;
use std::collections::HashMap;
use uuid::Uuid;

/// A store for size ticks.
#[async_trait]
pub trait SizeTickStore {
    /// Persists a size tick.
    async fn create(&self, contract_id: Uuid, tick: &Tick) -> Result<(), StoreError>;

    /// Returns latest size tick of each type for given contracts.
    async fn latest(&self, contract_ids: &[Uuid]) -> Result<HashMap<Uuid, Vec<Tick>>, StoreError>;
}
