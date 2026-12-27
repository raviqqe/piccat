//! An account store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresAccountStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoAccountStore;
use async_trait::async_trait;
use piccat_core::{AccountId, BrokerKind, store::StoreError};

/// An account store.
#[async_trait]
pub trait AccountStore {
    /// Returns an account ID.
    async fn get(
        &self,
        broker: BrokerKind,
        external_account: &str,
    ) -> Result<AccountId, StoreError>;
}
