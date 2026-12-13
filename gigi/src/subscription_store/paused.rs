//! A paused subscription store.

use super::{SubscriptionStore, TursoSubscriptionStore};
use crate::subscription::{Subscription, SubscriptionKind};
use async_trait::async_trait;
use pickat_core::{ContractId, store::StoreError};
use tokio::sync::Notify;

/// A subscription store operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubscriptionStoreOperation {
    /// A creation.
    Create,
    /// A deletion.
    Delete,
}

/// A subscription store pausing an operation until it is resumed.
pub struct PausedSubscriptionStore {
    store: TursoSubscriptionStore,
    operation: SubscriptionStoreOperation,
    paused: Notify,
    resumed: Notify,
}

impl PausedSubscriptionStore {
    /// Creates a subscription store.
    pub fn new(store: TursoSubscriptionStore, operation: SubscriptionStoreOperation) -> Self {
        Self {
            store,
            operation,
            paused: Notify::new(),
            resumed: Notify::new(),
        }
    }

    /// Waits until the operation is paused.
    pub async fn wait_pause(&self) {
        self.paused.notified().await;
    }

    /// Resumes the operation.
    pub fn resume(&self) {
        self.resumed.notify_one();
    }

    async fn pause(&self, operation: SubscriptionStoreOperation) {
        if operation == self.operation {
            self.paused.notify_one();
            self.resumed.notified().await;
        }
    }
}

#[async_trait]
impl SubscriptionStore for PausedSubscriptionStore {
    async fn create(&self, subscription: &Subscription) -> Result<(), StoreError> {
        self.pause(SubscriptionStoreOperation::Create).await;
        self.store.create(subscription).await
    }

    async fn delete(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
    ) -> Result<(), StoreError> {
        self.pause(SubscriptionStoreOperation::Delete).await;
        self.store.delete(contract_id, kind).await
    }

    async fn get(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
    ) -> Result<Option<Subscription>, StoreError> {
        self.store.get(contract_id, kind).await
    }

    async fn list(&self, kind: SubscriptionKind) -> Result<Vec<Subscription>, StoreError> {
        self.store.list(kind).await
    }

    async fn count(&self, kind: SubscriptionKind) -> Result<u64, StoreError> {
        self.store.count(kind).await
    }
}
