//! A contract store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresContractStore;
pub use self::turso::TursoContractStore;
use crate::{Contract, ContractId, ContractValue, Currency, store::StoreError};
use async_trait::async_trait;

/// A store for tradeable contracts.
#[async_trait]
pub trait ContractStore {
    /// Creates a contract.
    async fn create(&self, value: &ContractValue) -> Result<Contract, StoreError>;

    /// Returns a contract by ID.
    async fn get(&self, id: ContractId) -> Result<Contract, StoreError>;

    /// Lists contracts by IDs.
    async fn list(&self, ids: &[ContractId]) -> Result<Vec<Contract>, StoreError>;

    /// Finds a contract by symbol, currency, and exchange.
    // TODO Use `ContractValue`?
    async fn find(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: &str,
    ) -> Result<Option<Contract>, StoreError>;
}
