//! A size tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakeSizeTickStore;
pub use self::postgres::PostgresSizeTickStore;
use crate::{ContractId, Tick, trade_store::StoreError};
use alloc::collections::BTreeSet;
use async_trait::async_trait;
use std::collections::HashMap;

/// A store for size ticks.
#[async_trait]
pub trait SizeTickStore {
    /// Persists a size tick.
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError>;

    /// Returns latest size tick of each type for given contracts.
    async fn latest(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<HashMap<ContractId, Vec<Tick>>, StoreError>;
}
