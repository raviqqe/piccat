//! A price tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakePriceTickStore;
pub use self::postgres::PostgresPriceTickStore;
use crate::{ContractId, Tick, trade_store::StoreError};
use alloc::collections::BTreeSet;
use async_trait::async_trait;
use std::collections::HashMap;

/// A store for price ticks.
#[async_trait]
pub trait PriceTickStore {
    /// Persists a price tick.
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError>;

    /// Returns latest price tick of each type for given contracts.
    async fn latest(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<HashMap<ContractId, Vec<Tick>>, StoreError>;
}
