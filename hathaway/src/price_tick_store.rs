//! A price tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakePriceTickStore;
pub use self::postgres::PostgresPriceTickStore;
use crate::{Tick, trade_store::StoreError};
use async_trait::async_trait;
use std::collections::HashMap;
use uuid::Uuid;

/// A store for price ticks.
#[async_trait]
pub trait PriceTickStore {
    /// Persists a price tick.
    async fn create(&self, contract_id: Uuid, tick: &Tick) -> Result<(), StoreError>;

    /// Returns latest price tick of each type for given contracts.
    async fn latest(&self, contract_ids: &[Uuid]) -> Result<HashMap<Uuid, Vec<Tick>>, StoreError>;
}
