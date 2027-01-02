//! A subscription slot.

use super::{SubscriptionManager, SubscriptionManagerError, SubscriptionStream};
use crate::{
    contract_lock_set::ContractLock, external_broker_client::ExternalBrokerClientError,
    subscription::Subscription,
};
use alloc::sync::Arc;
use core::{error::Error, future::Future};
use piccat_core::ContractId;
use tokio::{spawn, sync::OwnedSemaphorePermit};
use tokio_util::task::TaskTracker;

/// A subscription slot.
pub struct SubscriptionSlot<T> {
    manager: Arc<SubscriptionManager<T>>,
    subscription: Subscription,
    permit: OwnedSemaphorePermit,
    lock: ContractLock,
}

impl<T: Send + Sync + 'static> SubscriptionSlot<T> {
    pub(super) const fn new(
        manager: Arc<SubscriptionManager<T>>,
        subscription: Subscription,
        permit: OwnedSemaphorePermit,
        lock: ContractLock,
    ) -> Self {
        Self {
            manager,
            subscription,
            permit,
            lock,
        }
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.subscription.contract_id()
    }

    /// Starts a stream with a consumer.
    pub async fn start<E: Error + From<SubscriptionManagerError> + Send + 'static>(
        self,
        state: T,
        consumer: impl Future<Output = Result<ExternalBrokerClientError, E>> + Send + 'static,
    ) -> Result<(), SubscriptionManagerError> {
        // Keep the store and memory consistent on cancellation.
        spawn(async move {
            let Self {
                manager,
                subscription,
                permit,
                lock: _lock,
            } = self;
            let contract_id = subscription.contract_id();

            manager.store.create(&subscription).await?;

            // Keep the entry so that an immediate failure reaches the client.
            let mut entry = manager
                .subscriptions
                .entry_async(contract_id)
                .await
                .or_default();
            let tracker = TaskTracker::new();
            let consumer = tracker.spawn({
                let manager = manager.clone();

                async move {
                    let error = consumer.await?;

                    manager
                        .subscriptions
                        .update_async(&contract_id, |_, subscription| subscription.fail(&error))
                        .await;

                    Ok::<_, E>(())
                }
            });

            entry.get_mut().set_stream(SubscriptionStream::new(
                state,
                subscription.subscribed_at(),
                consumer.abort_handle(),
                tracker,
                permit,
            ));
            entry.get_mut().add_client(subscription.client());
            drop(entry);

            manager.transient_job_processor.spawn(async move {
                match consumer.await {
                    Ok(result) => result,
                    Err(error) if error.is_cancelled() => Ok(()),
                    Err(error) => Err(SubscriptionManagerError::from(error).into()),
                }
            })?;

            Ok(())
        })
        .await?
    }
}
