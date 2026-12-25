//! A contract store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresContractStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoContractStore;
use async_trait::async_trait;
use piccat_core::{ContractId, ContractValue, store::StoreError};

/// A store for tradeable contracts.
#[async_trait]
pub trait ContractStore {
    /// Creates a contract, or returns an ID of an existing one.
    async fn create(&self, value: &ContractValue) -> Result<ContractId, StoreError>;

    /// Returns a contract by ID.
    async fn get(&self, id: ContractId) -> Result<ContractValue, StoreError>;

    /// Lists contracts by IDs.
    async fn list(
        &self,
        ids: &[ContractId],
    ) -> Result<Vec<(ContractId, ContractValue)>, StoreError>;

    /// Finds a contract by value.
    async fn find(&self, value: &ContractValue) -> Result<Option<ContractId>, StoreError>;
}

#[cfg(any(test, feature = "postgres", feature = "turso"))]
fn invalid_security_type(name: &str) -> StoreError {
    StoreError::new(format!("invalid security type in database: {name}"))
}
