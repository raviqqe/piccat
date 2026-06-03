//! An account store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresAccountStore;
pub use self::turso::TursoAccountStore;
use async_trait::async_trait;
use mafty::store::StoreError;
use uuid::Uuid;

/// An account store.
#[async_trait]
pub trait AccountStore {
    /// Returns an account ID.
    // TODO Pass a broker kind.
    async fn get(&self, external_account: &str) -> Result<Uuid, StoreError>;
}
