//! An external order store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresExternalOrderStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoExternalOrderStore;
use crate::external_broker_client::ExternalOrder;
use async_trait::async_trait;
use piccat_core::{AccountId, store::StoreError};
use uuid::Uuid;

/// An external order store.
#[async_trait]
pub trait ExternalOrderStore {
    /// Creates an order.
    async fn create(
        &self,
        order_id: Uuid,
        external_order: &ExternalOrder,
    ) -> Result<(), StoreError>;

    /// Returns an order.
    async fn get(&self, order_id: Uuid) -> Result<Option<ExternalOrder>, StoreError>;

    /// Resolves an order ID by an external ID.
    async fn resolve_id(
        &self,
        external_id: &str,
        account: AccountId,
    ) -> Result<Option<Uuid>, StoreError>;
}
