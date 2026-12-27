//! A subscription slot.

use super::{SharedSubscriptionError, SharedSubscriptionMap, SubscriptionStream};
use crate::{
    contract_lock_set::ContractLock, external_broker_client::ExternalBrokerClientError,
    subscription::Subscription,
};
use core::{error::Error, future::Future};
use piccat_core::ContractId;
use tokio::{spawn, sync::OwnedSemaphorePermit, task::JoinError};
use tokio_util::task::TaskTracker;

/// A slot for a new stream of a contract under the subscription limit.
///
/// Dropping it without starting a stream changes nothing.
pub struct SubscriptionSlot<T> {
    map: SharedSubscriptionMap<T>,
    subscription: Subscription,
    permit: OwnedSemaphorePermit,
    lock: ContractLock,
}

impl<T: Send + Sync + 'static> SubscriptionSlot<T> {
    pub(super) const fn new(
        map: SharedSubscriptionMap<T>,
        subscription: Subscription,
        permit: OwnedSemaphorePermit,
        lock: ContractLock,
    ) -> Self {
        Self {
            map,
            subscription,
            permit,
            lock,
        }
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.subscription.contract_id()
    }

    /// Starts a stream whose consumer returns an error that ends it.
    ///
    /// It finishes even if its caller is dropped so that the store always matches the memory.
    pub async fn start<E: Error + From<JoinError> + Send + 'static>(
        self,
        state: T,
        consumer: impl Future<Output = Result<ExternalBrokerClientError, E>> + Send + 'static,
    ) -> Result<(), SharedSubscriptionError> {
        spawn(async move {
            let Self {
                map,
                subscription,
                permit,
                lock: _lock,
            } = self;
            let contract_id = subscription.contract_id();

            map.store.create(&subscription).await?;

            // Keep the entry until the end so that a failure of the stream waits for its client.
            let mut entry = map
                .subscriptions
                .entry_async(contract_id)
                .await
                .or_default();
            let subscriptions = map.subscriptions.clone();
            let tracker = TaskTracker::new();
            let consumer = tracker.spawn(async move {
                let error = consumer.await?;

                subscriptions
                    .update_async(&contract_id, |_, subscription| subscription.fail(&error))
                    .await;

                Ok::<_, E>(())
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

            map.transient_job_processor.spawn(async move {
                match consumer.await {
                    Ok(result) => result,
                    Err(error) if error.is_cancelled() => Ok(()),
                    Err(error) => Err(error.into()),
                }
            })?;

            Ok(())
        })
        .await?
    }
}
