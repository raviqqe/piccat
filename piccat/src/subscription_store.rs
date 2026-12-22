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
use crate::subscription::{Subscription, SubscriptionKind, SubscriptionKindError};
use async_trait::async_trait;
use piccat_core::{ContractId, store::StoreError};

impl From<SubscriptionKindError> for StoreError {
    fn from(error: SubscriptionKindError) -> Self {
        Self::new(format!("invalid subscription kind in database: {error}"))
    }
}

/// A store for market subscriptions.
#[async_trait]
pub trait SubscriptionStore {
    /// Creates a subscription, overwriting any existing one of the same kind.
    async fn create(&self, subscription: &Subscription) -> Result<(), StoreError>;

    /// Deletes a subscription.
    async fn delete(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
    ) -> Result<(), StoreError>;

    /// Returns a subscription.
    async fn get(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
    ) -> Result<Option<Subscription>, StoreError>;

    /// Lists subscriptions.
    async fn list(&self, kind: SubscriptionKind) -> Result<Vec<Subscription>, StoreError>;

    /// Counts subscriptions.
    async fn count(&self, kind: SubscriptionKind) -> Result<u64, StoreError>;
}
