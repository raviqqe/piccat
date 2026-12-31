//! A subscription store.

#[cfg(test)]
mod paused;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(test)]
pub use self::paused::{PausedSubscriptionStore, SubscriptionStoreOperation};
#[cfg(feature = "postgres")]
pub use self::postgres::PostgresSubscriptionStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoSubscriptionStore;
use crate::{
    ClientId, ClientIdError,
    subscription::{Subscription, SubscriptionKind, SubscriptionKindError},
};
use async_trait::async_trait;
use piccat_core::{ContractId, store::StoreError};

impl From<SubscriptionKindError> for StoreError {
    fn from(error: SubscriptionKindError) -> Self {
        Self::new(format!("invalid subscription kind in database: {error}"))
    }
}

impl From<ClientIdError> for StoreError {
    fn from(error: ClientIdError) -> Self {
        Self::new(error)
    }
}

/// A store for market subscriptions.
#[async_trait]
pub trait SubscriptionStore {
    /// Creates a subscription, overwriting any existing one of the same client and kind.
    async fn create(&self, subscription: &Subscription) -> Result<(), StoreError>;

    /// Deletes a subscription.
    async fn delete(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
        client: ClientId,
    ) -> Result<(), StoreError>;

    /// Deletes subscriptions of clients other than given ones.
    async fn retain_clients(&self, clients: &[ClientId]) -> Result<(), StoreError>;

    /// Lists subscriptions.
    async fn list(&self, kind: SubscriptionKind) -> Result<Vec<Subscription>, StoreError>;

    /// Counts subscribed contracts.
    async fn count(&self, kind: SubscriptionKind) -> Result<u64, StoreError>;
}
