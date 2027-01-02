//! A subscription manager.

mod contract_subscription;
mod error;
mod slot;
mod stream;

use self::contract_subscription::ContractSubscription;
pub use self::{
    error::SubscriptionManagerError, slot::SubscriptionSlot, stream::SubscriptionStream,
};
use crate::{
    ClientId,
    contract_lock_set::ContractLockSet,
    external_broker_client::ExternalBrokerClientError,
    subscription::{Subscription, SubscriptionKind},
    subscription_store::SubscriptionStore,
};
use alloc::sync::Arc;
use jiff::Timestamp;
use piccat_core::{ContractId, Timer, TransientJobProcessor};
use scc::HashMap;
use tokio::{
    spawn,
    sync::{Semaphore, watch},
};
use tracing::warn;

/// A subscription manager.
pub struct SubscriptionManager<T> {
    kind: SubscriptionKind,
    limit: usize,
    permits: Arc<Semaphore>,
    // Map entries block other contracts too. Hold these locks across slow operations instead.
    locks: ContractLockSet,
    subscriptions: HashMap<ContractId, ContractSubscription<T>>,
    store: Arc<dyn SubscriptionStore + Send + Sync>,
    transient_job_processor: Arc<TransientJobProcessor>,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl<T: Send + Sync + 'static> SubscriptionManager<T> {
    /// Creates a manager.
    pub fn new(
        kind: SubscriptionKind,
        limit: Option<usize>,
        store: Arc<dyn SubscriptionStore + Send + Sync>,
        transient_job_processor: Arc<TransientJobProcessor>,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Self {
        let limit = limit.unwrap_or(usize::MAX).min(Semaphore::MAX_PERMITS);

        Self {
            kind,
            limit,
            permits: Semaphore::new(limit).into(),
            locks: Default::default(),
            subscriptions: Default::default(),
            store,
            transient_job_processor,
            timer,
        }
    }

    /// Restores subscriptions.
    pub async fn restore<E: From<SubscriptionManagerError>>(
        self: &Arc<Self>,
        start: impl AsyncFn(SubscriptionSlot<T>) -> Result<(), E>,
    ) -> Result<(), E> {
        for subscription in self
            .store
            .list(self.kind)
            .await
            .map_err(SubscriptionManagerError::from)?
        {
            let contract_id = subscription.contract_id();
            let client = subscription.client();

            match self
                .join_since(contract_id, client, Some(subscription.subscribed_at()))
                .await
            {
                Ok(Some(slot)) => start(slot).await?,
                Ok(None) => {}
                Err(SubscriptionManagerError::LimitReached(limit)) => {
                    warn!(
                        kind = %self.kind,
                        limit,
                        %client,
                        contract = %contract_id,
                        "deleting subscription beyond the limit",
                    );

                    self.store
                        .delete(contract_id, self.kind, client)
                        .await
                        .map_err(SubscriptionManagerError::from)?;
                }
                Err(error) => return Err(error.into()),
            }
        }

        Ok(())
    }

    /// Adds a client to a stream, or returns a slot for a new one.
    pub async fn join(
        self: &Arc<Self>,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<Option<SubscriptionSlot<T>>, SubscriptionManagerError> {
        self.join_since(contract_id, client, None).await
    }

    async fn join_since(
        self: &Arc<Self>,
        contract_id: ContractId,
        client: ClientId,
        since: Option<Timestamp>,
    ) -> Result<Option<SubscriptionSlot<T>>, SubscriptionManagerError> {
        let manager = self.clone();
        let lock = self.locks.lock(contract_id).await;

        // Keep the store and memory consistent on cancellation.
        let (joined, lock) = spawn(async move {
            Ok::<_, SubscriptionManagerError>((
                manager.join_stream(contract_id, client).await?,
                lock,
            ))
        })
        .await??;

        if joined {
            return Ok(None);
        }

        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| SubscriptionManagerError::LimitReached(self.limit))?;

        Ok(Some(SubscriptionSlot::new(
            self.clone(),
            Subscription::new(
                client,
                contract_id,
                self.kind,
                match since {
                    Some(since) => since,
                    None => self.timer.now().await,
                },
            ),
            permit,
            lock,
        )))
    }

    async fn join_stream(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<bool, SubscriptionManagerError> {
        let Some((subscribed, subscribed_at)) = self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .stream()
                    .map(|stream| (subscription.is_subscribed(client), stream.subscribed_at()))
            })
            .await
            .flatten()
        else {
            return Ok(false);
        };

        if subscribed {
            return Ok(true);
        }

        self.store
            .create(&Subscription::new(
                client,
                contract_id,
                self.kind,
                subscribed_at,
            ))
            .await?;

        let (joined, present) = self
            .subscriptions
            .update_async(&contract_id, |_, subscription| {
                (
                    subscription.add_client(client),
                    subscription.has_client(client),
                )
            })
            .await
            .unwrap_or_default();

        // The stream has failed in the meantime. Clients with earlier errors stay subscribed in the
        // store until they leave.
        if !present {
            self.store.delete(contract_id, self.kind, client).await?;
        }

        Ok(joined)
    }

    /// Removes a client from a contract, and stops its stream if unused.
    pub async fn leave(
        self: &Arc<Self>,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), SubscriptionManagerError> {
        let manager = self.clone();
        let lock = self.locks.lock(contract_id).await;

        if !self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.has_client(client)
            })
            .await
            .unwrap_or(false)
        {
            return Err(SubscriptionManagerError::ContractNotSubscribed(contract_id));
        }

        // Keep the store and memory consistent on cancellation.
        spawn(async move {
            let _lock = lock;

            manager
                .store
                .delete(contract_id, manager.kind, client)
                .await?;

            let mut stream = None;

            manager
                .subscriptions
                .remove_if_async(&contract_id, |subscription| {
                    stream = subscription.remove_client(client);
                    subscription.is_empty()
                })
                .await;

            // Keep the lock because the old consumer could change a new stream.
            if let Some(stream) = stream {
                stream.stop().await;
            }

            Ok(())
        })
        .await?
    }

    /// Returns whether a client subscribes to a contract.
    pub async fn is_subscribed(&self, contract_id: ContractId, client: ClientId) -> bool {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.is_subscribed(client)
            })
            .await
            .unwrap_or(false)
    }

    /// Returns IDs of contracts that a client subscribes to.
    pub async fn contract_ids(&self, client: ClientId) -> Vec<ContractId> {
        let mut ids = vec![];

        self.subscriptions
            .iter_async(|id, subscription| {
                if subscription.is_subscribed(client) {
                    ids.push(*id);
                }

                true
            })
            .await;

        ids
    }

    /// Reads a stream of a client.
    pub async fn read<U>(
        &self,
        contract_id: ContractId,
        client: ClientId,
        read: impl FnOnce(&SubscriptionStream<T>) -> U,
    ) -> Result<U, SubscriptionManagerError> {
        Ok(self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .client_stream(client)
                    .map(|result| result.map(read))
            })
            .await
            .flatten()
            .ok_or(SubscriptionManagerError::ContractNotSubscribed(contract_id))??)
    }

    /// Returns a receiver of an error of a client.
    pub async fn receiver(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<watch::Receiver<Option<ExternalBrokerClientError>>, SubscriptionManagerError> {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.client_receiver(client)
            })
            .await
            .flatten()
            .ok_or(SubscriptionManagerError::ContractNotSubscribed(contract_id))
    }

    /// Updates a state of a stream.
    pub async fn update(&self, contract_id: ContractId, update: impl FnOnce(&mut T)) {
        self.subscriptions
            .update_async(&contract_id, |_, subscription| {
                if let Some(stream) = subscription.stream_mut() {
                    update(stream.state_mut());
                }
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoSubscriptionStore,
        contract_store::ContractStore,
        store::turso::create_test_database,
        subscription_store::{PausedSubscriptionStore, SubscriptionStoreOperation},
        test::{CLIENT, OTHER_CLIENT, sample_time},
    };
    use alloc::collections::BTreeSet;
    use core::{cell::Cell, future::pending, time::Duration};
    use piccat_core::{ClockTimer, ContractValue, Currency, JobError};
    use std::sync::mpsc::channel;
    use tokio::{
        sync::oneshot,
        task::{JoinHandle, yield_now},
        time::{sleep, timeout},
    };

    const KIND: SubscriptionKind = SubscriptionKind::MarketData;
    const TEST_TIMEOUT: Duration = Duration::from_secs(5);
    const BLOCK_TIMEOUT: Duration = Duration::from_millis(50);

    type StreamSender = oneshot::Sender<ExternalBrokerClientError>;

    async fn create_store<const N: usize>() -> (TursoSubscriptionStore, [ContractId; N]) {
        let database = create_test_database().await;
        let contract_store = TursoContractStore::new(database.clone());
        let mut ids = vec![];

        for index in 0..N {
            ids.push(
                contract_store
                    .create(&ContractValue::new(
                        index.to_string(),
                        Currency::Usd,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap(),
            );
        }

        (
            TursoSubscriptionStore::new(database),
            ids.try_into().unwrap(),
        )
    }

    fn create_manager_with_limit<T: Send + Sync + 'static>(
        store: Arc<dyn SubscriptionStore + Send + Sync>,
        kind: SubscriptionKind,
        limit: Option<usize>,
    ) -> Arc<SubscriptionManager<T>> {
        SubscriptionManager::new(
            kind,
            limit,
            store,
            TransientJobProcessor::new().into(),
            Arc::new(ClockTimer::new()),
        )
        .into()
    }

    async fn create_manager<const N: usize>(
        limit: Option<usize>,
    ) -> (
        Arc<SubscriptionManager<()>>,
        Arc<TursoSubscriptionStore>,
        [ContractId; N],
    ) {
        let (store, ids) = create_store().await;
        let store = Arc::new(store);

        (
            create_manager_with_limit(store.clone(), KIND, limit),
            store,
            ids,
        )
    }

    async fn create_paused_manager<const N: usize>(
        operation: SubscriptionStoreOperation,
        limit: Option<usize>,
    ) -> (
        Arc<SubscriptionManager<()>>,
        Arc<PausedSubscriptionStore>,
        [ContractId; N],
    ) {
        let (store, ids) = create_store().await;
        let store = Arc::new(PausedSubscriptionStore::new(store, operation));

        (
            create_manager_with_limit(store.clone(), KIND, limit),
            store,
            ids,
        )
    }

    async fn create_manager_with_every_kind(
        kind: SubscriptionKind,
        limit: Option<usize>,
    ) -> (
        Arc<SubscriptionManager<()>>,
        Arc<TursoSubscriptionStore>,
        ContractId,
    ) {
        let (store, [id]) = create_store().await;
        let store = Arc::new(store);

        for other_kind in SubscriptionKind::ALL {
            store
                .create(&Subscription::new(*CLIENT, id, other_kind, sample_time()))
                .await
                .unwrap();
        }

        (
            create_manager_with_limit(store.clone(), kind, limit),
            store,
            id,
        )
    }

    async fn start(slot: SubscriptionSlot<()>) -> Result<StreamSender, SubscriptionManagerError> {
        let (sender, receiver) = oneshot::channel();

        slot.start((), async move {
            Ok::<_, SubscriptionManagerError>(
                receiver
                    .await
                    .unwrap_or_else(|_| ExternalBrokerClientError::new("sender dropped")),
            )
        })
        .await?;

        Ok(sender)
    }

    // Returns a sender only if a new stream starts.
    async fn subscribe(
        manager: &Arc<SubscriptionManager<()>>,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<Option<StreamSender>, SubscriptionManagerError> {
        Ok(
            if let Some(slot) = manager.join(contract_id, client).await? {
                Some(start(slot).await?)
            } else {
                None
            },
        )
    }

    fn spawn_subscription(
        manager: &Arc<SubscriptionManager<()>>,
        contract_id: ContractId,
        client: ClientId,
    ) -> JoinHandle<Result<Option<StreamSender>, SubscriptionManagerError>> {
        let manager = manager.clone();

        spawn(async move { subscribe(&manager, contract_id, client).await })
    }

    fn spawn_leave(
        manager: &Arc<SubscriptionManager<()>>,
        contract_id: ContractId,
        client: ClientId,
    ) -> JoinHandle<Result<(), SubscriptionManagerError>> {
        let manager = manager.clone();

        spawn(async move { manager.leave(contract_id, client).await })
    }

    async fn read(
        manager: &SubscriptionManager<()>,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<Timestamp, SubscriptionManagerError> {
        manager
            .read(contract_id, client, SubscriptionStream::subscribed_at)
            .await
    }

    async fn wait_until(condition: impl AsyncFn() -> bool) {
        timeout(TEST_TIMEOUT, async {
            while !condition().await {
                yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    async fn fail(
        manager: &SubscriptionManager<()>,
        contract_id: ContractId,
        client: ClientId,
        sender: StreamSender,
    ) {
        sender.send(stream_error()).unwrap();
        wait_until(async || !manager.is_subscribed(contract_id, client).await).await;
    }

    fn stream_error() -> ExternalBrokerClientError {
        ExternalBrokerClientError::new("stream broken")
    }

    async fn stored(store: &impl SubscriptionStore) -> BTreeSet<(ContractId, ClientId)> {
        store
            .list(KIND)
            .await
            .unwrap()
            .iter()
            .map(|subscription| (subscription.contract_id(), subscription.client()))
            .collect()
    }

    async fn assert_blocked<T>(handle: &mut JoinHandle<T>) {
        assert!(timeout(BLOCK_TIMEOUT, handle).await.is_err());
    }

    async fn assert_only_kind_deleted(store: &impl SubscriptionStore, kind: SubscriptionKind) {
        for other_kind in SubscriptionKind::ALL {
            assert_eq!(
                store.list(other_kind).await.unwrap().is_empty(),
                other_kind == kind,
            );
        }
    }

    mod stream {
        use super::*;

        #[tokio::test]
        async fn start_stream() {
            let (manager, store, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            assert!(sender.is_some());
            assert!(manager.is_subscribed(id, *CLIENT).await);
            assert_eq!(manager.contract_ids(*CLIENT).await, [id]);
            assert!(
                manager
                    .receiver(id, *CLIENT)
                    .await
                    .unwrap()
                    .borrow()
                    .is_none()
            );
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn join_stream_twice() {
            let (manager, _, [id]) = create_manager(None).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();
            let time = read(&manager, id, *CLIENT).await;

            assert!(subscribe(&manager, id, *CLIENT).await.unwrap().is_none());
            assert_eq!(read(&manager, id, *CLIENT).await, time);
        }

        #[tokio::test]
        async fn reject_contract_not_subscribed() {
            let (manager, store, [id, other_id]) = create_manager(None).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();
            let error = SubscriptionManagerError::ContractNotSubscribed(other_id);

            assert!(!manager.is_subscribed(other_id, *CLIENT).await);
            assert_eq!(manager.contract_ids(*CLIENT).await, [id]);
            assert_eq!(
                read(&manager, other_id, *CLIENT).await.as_ref(),
                Err(&error),
            );
            assert_eq!(
                manager.receiver(other_id, *CLIENT).await.err().as_ref(),
                Some(&error),
            );
            assert_eq!(manager.leave(other_id, *CLIENT).await, Err(error));
            assert!(manager.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn end_stream_on_leave() {
            let (manager, store, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap().unwrap();
            let receiver = manager.receiver(id, *CLIENT).await.unwrap();

            manager.leave(id, *CLIENT).await.unwrap();

            wait_until(async || sender.is_closed()).await;
            assert!(!manager.is_subscribed(id, *CLIENT).await);
            assert!(receiver.has_changed().is_err());
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn delete_only_own_kind_on_leave() {
            for kind in SubscriptionKind::ALL {
                let (manager, store, id) = create_manager_with_every_kind(kind, None).await;
                let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();

                manager.leave(id, *CLIENT).await.unwrap();

                assert_only_kind_deleted(store.as_ref(), kind).await;
            }
        }

        #[tokio::test]
        async fn keep_error_until_new_stream() {
            let (manager, store, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap().unwrap();
            let receiver = manager.receiver(id, *CLIENT).await.unwrap();

            fail(&manager, id, *CLIENT, sender).await;

            assert_eq!(manager.contract_ids(*CLIENT).await, []);
            assert_eq!(
                read(&manager, id, *CLIENT).await,
                Err(SubscriptionManagerError::Client(stream_error())),
            );
            assert_eq!(*receiver.borrow(), Some(stream_error()));
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());

            let sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            assert!(sender.is_some());
            assert!(manager.is_subscribed(id, *CLIENT).await);
            assert!(receiver.has_changed().is_err());
        }

        #[tokio::test]
        async fn leave_after_stream_failure() {
            let (manager, store, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap().unwrap();

            fail(&manager, id, *CLIENT, sender).await;
            manager.leave(id, *CLIENT).await.unwrap();

            assert_eq!(
                read(&manager, id, *CLIENT).await,
                Err(SubscriptionManagerError::ContractNotSubscribed(id)),
            );
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn keep_error_on_dropped_slot() {
            let (manager, store, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap().unwrap();
            let receiver = manager.receiver(id, *CLIENT).await.unwrap();

            fail(&manager, id, *CLIENT, sender).await;
            drop(manager.join(id, *CLIENT).await.unwrap().unwrap());

            assert_eq!(
                read(&manager, id, *CLIENT).await,
                Err(SubscriptionManagerError::Client(stream_error())),
            );
            assert_eq!(*receiver.borrow(), Some(stream_error()));
            assert!(receiver.has_changed().is_ok());
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());

            manager.leave(id, *CLIENT).await.unwrap();

            assert_eq!(stored(store.as_ref()).await, [].into());
        }
    }

    mod clients {
        use super::*;

        #[tokio::test]
        async fn share_stream() {
            let (manager, store, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            assert!(sender.is_some());
            assert!(
                subscribe(&manager, id, *OTHER_CLIENT)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                read(&manager, id, *CLIENT).await.unwrap(),
                read(&manager, id, *OTHER_CLIENT).await.unwrap(),
            );

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert!(manager.is_subscribed(id, client).await);
                assert_eq!(manager.contract_ids(client).await, [id]);
            }

            assert_eq!(
                stored(store.as_ref()).await,
                [(id, *CLIENT), (id, *OTHER_CLIENT)].into(),
            );
        }

        #[tokio::test]
        async fn hide_subscription_of_other_client() {
            let (manager, store, [id]) = create_manager(None).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();
            let error = SubscriptionManagerError::ContractNotSubscribed(id);

            assert!(!manager.is_subscribed(id, *OTHER_CLIENT).await);
            assert_eq!(manager.contract_ids(*OTHER_CLIENT).await, []);
            assert_eq!(
                read(&manager, id, *OTHER_CLIENT).await.as_ref(),
                Err(&error),
            );
            assert_eq!(
                manager.receiver(id, *OTHER_CLIENT).await.err().as_ref(),
                Some(&error),
            );
            assert_eq!(manager.leave(id, *OTHER_CLIENT).await, Err(error));
            assert!(manager.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn end_stream_with_last_client() {
            let (manager, store, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap().unwrap();

            subscribe(&manager, id, *OTHER_CLIENT).await.unwrap();
            manager.leave(id, *CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(!sender.is_closed());
            assert!(!manager.is_subscribed(id, *CLIENT).await);
            assert!(manager.is_subscribed(id, *OTHER_CLIENT).await);

            manager.leave(id, *OTHER_CLIENT).await.unwrap();

            wait_until(async || sender.is_closed()).await;
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn keep_error_on_new_stream_of_other_client() {
            let (manager, _, [id]) = create_manager(None).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap().unwrap();

            subscribe(&manager, id, *OTHER_CLIENT).await.unwrap();
            fail(&manager, id, *CLIENT, sender).await;

            assert!(!manager.is_subscribed(id, *OTHER_CLIENT).await);

            let sender = subscribe(&manager, id, *OTHER_CLIENT).await.unwrap();

            assert!(sender.is_some());
            assert!(manager.is_subscribed(id, *OTHER_CLIENT).await);
            assert_eq!(
                read(&manager, id, *CLIENT).await,
                Err(SubscriptionManagerError::Client(stream_error())),
            );

            assert!(subscribe(&manager, id, *CLIENT).await.unwrap().is_none());
            assert!(manager.is_subscribed(id, *CLIENT).await);
        }

        #[tokio::test]
        async fn join_other_contracts_with_occupied_slot() {
            // Some other contracts almost surely share a map bucket with the first one.
            let (manager, _, [id, other_ids @ ..]) = create_manager::<17>(None).await;
            let mut senders = vec![];

            for id in other_ids {
                senders.push(subscribe(&manager, id, *CLIENT).await.unwrap());
            }

            let _slot = manager.join(id, *CLIENT).await.unwrap().unwrap();

            timeout(TEST_TIMEOUT, async {
                for id in other_ids {
                    assert!(
                        subscribe(&manager, id, *OTHER_CLIENT)
                            .await
                            .unwrap()
                            .is_none()
                    );
                }
            })
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn subscribe_during_leave_of_other_client() {
            let (manager, store, [id]) =
                create_paused_manager(SubscriptionStoreOperation::Delete, None).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();
            let leave = spawn_leave(&manager, id, *CLIENT);

            store.wait_pause().await;

            let mut subscription = spawn_subscription(&manager, id, *OTHER_CLIENT);

            assert_blocked(&mut subscription).await;
            store.resume();
            leave.await.unwrap().unwrap();

            let sender = subscription.await.unwrap().unwrap();

            assert!(sender.is_some());
            assert!(manager.is_subscribed(id, *OTHER_CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [(id, *OTHER_CLIENT)].into());
        }

        #[tokio::test]
        async fn start_one_stream_for_concurrent_clients() {
            let (manager, _, [id]) = create_manager(None).await;
            let subscriptions =
                [*CLIENT, *OTHER_CLIENT].map(|client| spawn_subscription(&manager, id, client));
            let mut senders = vec![];

            for subscription in subscriptions {
                senders.extend(subscription.await.unwrap().unwrap());
            }

            assert_eq!(senders.len(), 1);

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert!(manager.is_subscribed(id, client).await);
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn start_new_stream_after_old_consumer_of_other_client_ends() {
            let (manager, _, [id]) = create_manager(None).await;
            let (start_sender, start_receiver) = oneshot::channel();
            let (resume_sender, resume_receiver) = channel();
            let slot = manager.join(id, *CLIENT).await.unwrap().unwrap();

            slot.start((), async move {
                start_sender.send(()).unwrap();
                // Block the thread to delay cancellation.
                resume_receiver.recv().unwrap();

                pending::<Result<_, SubscriptionManagerError>>().await
            })
            .await
            .unwrap();
            start_receiver.await.unwrap();

            let mut leave = spawn_leave(&manager, id, *CLIENT);

            wait_until(async || !manager.is_subscribed(id, *CLIENT).await).await;

            let mut subscription = spawn_subscription(&manager, id, *OTHER_CLIENT);

            assert_blocked(&mut leave).await;
            assert_blocked(&mut subscription).await;
            resume_sender.send(()).unwrap();
            timeout(TEST_TIMEOUT, leave)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(
                timeout(TEST_TIMEOUT, subscription)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                    .is_some()
            );
        }

        #[tokio::test]
        async fn reject_contract_of_other_client_beyond_limit() {
            let (manager, store, [id, other_id]) = create_manager(Some(1)).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            assert_eq!(
                subscribe(&manager, other_id, *OTHER_CLIENT).await.err(),
                Some(SubscriptionManagerError::LimitReached(1)),
            );
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn join_stream_of_other_client_at_limit() {
            let (manager, _, [id]) = create_manager(Some(1)).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            assert!(
                subscribe(&manager, id, *OTHER_CLIENT)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn release_slot_with_last_client() {
            let (manager, _, [id, other_id]) = create_manager(Some(1)).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            subscribe(&manager, id, *OTHER_CLIENT).await.unwrap();
            manager.leave(id, *CLIENT).await.unwrap();

            assert_eq!(
                subscribe(&manager, other_id, *CLIENT).await.err(),
                Some(SubscriptionManagerError::LimitReached(1)),
            );

            manager.leave(id, *OTHER_CLIENT).await.unwrap();

            assert!(
                subscribe(&manager, other_id, *CLIENT)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    mod concurrency {
        use super::*;

        #[tokio::test]
        async fn subscribe_during_leave() {
            let (manager, store, [id]) =
                create_paused_manager(SubscriptionStoreOperation::Delete, None).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();
            let leave = spawn_leave(&manager, id, *CLIENT);

            store.wait_pause().await;

            let mut subscription = spawn_subscription(&manager, id, *CLIENT);

            assert_blocked(&mut subscription).await;
            store.resume();
            leave.await.unwrap().unwrap();

            let sender = subscription.await.unwrap().unwrap();

            assert!(sender.is_some());
            assert!(manager.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn leave_during_subscription() {
            let (manager, store, [id]) =
                create_paused_manager(SubscriptionStoreOperation::Create, None).await;
            let subscription = spawn_subscription(&manager, id, *CLIENT);

            store.wait_pause().await;

            let mut leave = spawn_leave(&manager, id, *CLIENT);

            assert_blocked(&mut leave).await;
            store.resume();

            let _sender = subscription.await.unwrap().unwrap();

            leave.await.unwrap().unwrap();
            assert!(!manager.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn start_one_stream_for_concurrent_subscriptions() {
            let (manager, _, [id]) = create_manager(None).await;
            let subscriptions = [0; 2].map(|_| spawn_subscription(&manager, id, *CLIENT));
            let mut senders = vec![];

            for subscription in subscriptions {
                senders.extend(subscription.await.unwrap().unwrap());
            }

            assert_eq!(senders.len(), 1);
            assert!(manager.is_subscribed(id, *CLIENT).await);
        }

        #[tokio::test]
        async fn use_other_contracts_with_occupied_slot() {
            // Some other contracts almost surely share a map bucket with the first one.
            let (manager, _, [id, other_ids @ ..]) = create_manager::<17>(None).await;
            let mut senders = vec![];

            for id in other_ids {
                senders.push(subscribe(&manager, id, *CLIENT).await.unwrap());
            }

            let _slot = manager.join(id, *CLIENT).await.unwrap().unwrap();

            timeout(TEST_TIMEOUT, async {
                assert_eq!(manager.contract_ids(*CLIENT).await.len(), other_ids.len());

                for id in other_ids {
                    read(&manager, id, *CLIENT).await.unwrap();
                    manager.leave(id, *CLIENT).await.unwrap();
                }
            })
            .await
            .unwrap();
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn start_new_stream_after_old_consumer_ends() {
            let (manager, _, [id]) = create_manager(None).await;
            let (start_sender, start_receiver) = oneshot::channel();
            let (resume_sender, resume_receiver) = channel();
            let slot = manager.join(id, *CLIENT).await.unwrap().unwrap();

            slot.start((), async move {
                start_sender.send(()).unwrap();
                // Block the thread to delay cancellation.
                resume_receiver.recv().unwrap();

                pending::<Result<_, SubscriptionManagerError>>().await
            })
            .await
            .unwrap();
            start_receiver.await.unwrap();

            let mut leave = spawn_leave(&manager, id, *CLIENT);

            wait_until(async || !manager.is_subscribed(id, *CLIENT).await).await;

            let mut subscription = spawn_subscription(&manager, id, *CLIENT);

            assert_blocked(&mut leave).await;
            assert_blocked(&mut subscription).await;
            resume_sender.send(()).unwrap();
            timeout(TEST_TIMEOUT, leave)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(
                timeout(TEST_TIMEOUT, subscription)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                    .is_some()
            );
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn keep_consumer_from_changing_new_stream() {
            let (store, [id]) = create_store().await;
            let manager = create_manager_with_limit::<usize>(Arc::new(store), KIND, None);
            let (start_sender, start_receiver) = oneshot::channel();
            let (resume_sender, resume_receiver) = channel();
            let (end_sender, end_receiver) = oneshot::channel();
            let slot = manager.join(id, *CLIENT).await.unwrap().unwrap();

            slot.start(0, {
                let manager = manager.clone();

                async move {
                    start_sender.send(()).unwrap();
                    // Block the thread to delay cancellation.
                    resume_receiver.recv().unwrap();
                    manager.update(id, |state| *state = 42).await;
                    end_sender.send(()).unwrap();

                    pending::<Result<_, SubscriptionManagerError>>().await
                }
            })
            .await
            .unwrap();
            start_receiver.await.unwrap();

            let resubscription = spawn({
                let manager = manager.clone();

                async move {
                    manager.leave(id, *CLIENT).await.unwrap();

                    let slot = manager.join(id, *CLIENT).await.unwrap().unwrap();

                    slot.start(0, pending::<Result<_, SubscriptionManagerError>>())
                        .await
                        .unwrap();
                }
            });

            // Give the new stream a chance to start too early.
            sleep(BLOCK_TIMEOUT).await;
            resume_sender.send(()).unwrap();
            end_receiver.await.unwrap();
            timeout(TEST_TIMEOUT, resubscription)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                manager.read(id, *CLIENT, |stream| *stream.state()).await,
                Ok(0),
            );
        }

        #[tokio::test]
        async fn take_start_time_after_locking_contract() {
            let (manager, _, [id]) = create_manager(None).await;
            let slot = manager.join(id, *CLIENT).await.unwrap();
            let mut subscription = spawn_subscription(&manager, id, *CLIENT);

            assert_blocked(&mut subscription).await;

            let time = Timestamp::now();

            drop(slot);

            let _sender = subscription.await.unwrap().unwrap();

            assert!(read(&manager, id, *CLIENT).await.unwrap() >= time);
        }
    }

    mod failure_while_joining {
        use super::*;

        // Returns whether a client gets a slot.
        fn spawn_join(
            manager: &Arc<SubscriptionManager<()>>,
            contract_id: ContractId,
            client: ClientId,
        ) -> JoinHandle<Result<bool, SubscriptionManagerError>> {
            let manager = manager.clone();

            spawn(async move { Ok(manager.join(contract_id, client).await?.is_some()) })
        }

        // Fails a stream of the first client while the other client is joining it.
        async fn fail_stream_while_joining<const N: usize>(
            limit: Option<usize>,
        ) -> (
            Arc<SubscriptionManager<()>>,
            Arc<PausedSubscriptionStore>,
            [ContractId; N],
            JoinHandle<Result<bool, SubscriptionManagerError>>,
        ) {
            let (manager, store, ids) =
                create_paused_manager::<N>(SubscriptionStoreOperation::Create, limit).await;
            let id = ids[0];
            let subscription = spawn_subscription(&manager, id, *CLIENT);

            store.wait_pause().await;
            store.resume();

            let sender = subscription.await.unwrap().unwrap().unwrap();
            let join = spawn_join(&manager, id, *OTHER_CLIENT);

            store.wait_pause().await;
            fail(&manager, id, *CLIENT, sender).await;

            (manager, store, ids, join)
        }

        #[tokio::test]
        async fn return_slot() {
            let (manager, store, [id], join) = fail_stream_while_joining(None).await;

            store.resume();

            assert_eq!(join.await.unwrap(), Ok(true));
            assert!(!manager.is_subscribed(id, *OTHER_CLIENT).await);
        }

        #[tokio::test]
        async fn delete_subscription_without_new_stream() {
            let (_, store, [id], join) = fail_stream_while_joining(None).await;

            store.resume();
            join.await.unwrap().unwrap();

            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn delete_subscription_on_reached_limit() {
            let (manager, store, [id, other_id], join) = fail_stream_while_joining(Some(1)).await;
            let _slot = manager.join(other_id, *CLIENT).await.unwrap().unwrap();

            store.resume();

            assert_eq!(
                join.await.unwrap(),
                Err(SubscriptionManagerError::LimitReached(1)),
            );
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn keep_subscription_of_client_with_earlier_error() {
            let (manager, store, [id]) =
                create_paused_manager(SubscriptionStoreOperation::Create, None).await;
            let subscribe = async |client| {
                let subscription = spawn_subscription(&manager, id, client);

                store.wait_pause().await;
                store.resume();
                subscription.await.unwrap().unwrap()
            };

            fail(&manager, id, *CLIENT, subscribe(*CLIENT).await.unwrap()).await;

            let sender = subscribe(*OTHER_CLIENT).await.unwrap();
            let join = spawn_join(&manager, id, *CLIENT);

            store.wait_pause().await;
            fail(&manager, id, *OTHER_CLIENT, sender).await;
            store.resume();

            assert_eq!(join.await.unwrap(), Ok(true));
            assert_eq!(
                stored(store.as_ref()).await,
                [(id, *CLIENT), (id, *OTHER_CLIENT)].into(),
            );
        }
    }

    mod cancellation {
        use super::*;

        #[tokio::test]
        async fn finish_starting_stream() {
            let (manager, store, [id]) =
                create_paused_manager(SubscriptionStoreOperation::Create, None).await;
            let slot = manager.join(id, *CLIENT).await.unwrap().unwrap();
            let start = spawn(slot.start((), async {
                pending::<Result<_, SubscriptionManagerError>>().await
            }));

            store.wait_pause().await;
            start.abort();
            assert!(start.await.unwrap_err().is_cancelled());
            store.resume();

            wait_until(async || manager.is_subscribed(id, *CLIENT).await).await;
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn finish_joining_stream() {
            let (manager, store, [id]) =
                create_paused_manager(SubscriptionStoreOperation::Create, None).await;
            let subscription = spawn_subscription(&manager, id, *CLIENT);

            store.wait_pause().await;
            store.resume();

            let _sender = subscription.await.unwrap().unwrap();
            let subscription = spawn_subscription(&manager, id, *OTHER_CLIENT);

            store.wait_pause().await;
            subscription.abort();
            assert!(subscription.await.unwrap_err().is_cancelled());
            store.resume();

            wait_until(async || manager.is_subscribed(id, *OTHER_CLIENT).await).await;
            assert_eq!(
                stored(store.as_ref()).await,
                [(id, *CLIENT), (id, *OTHER_CLIENT)].into(),
            );
        }

        #[tokio::test]
        async fn finish_leave() {
            let (manager, store, [id]) =
                create_paused_manager(SubscriptionStoreOperation::Delete, None).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();
            let leave = spawn_leave(&manager, id, *CLIENT);

            store.wait_pause().await;
            leave.abort();
            assert!(leave.await.unwrap_err().is_cancelled());
            store.resume();

            wait_until(async || !manager.is_subscribed(id, *CLIENT).await).await;
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn unlock_contract_during_opening_of_stream() {
            let (manager, _, [id]) = create_manager(None).await;
            let subscription = spawn({
                let manager = manager.clone();

                async move {
                    let _slot = manager.join(id, *CLIENT).await.unwrap().unwrap();

                    pending::<()>().await;
                }
            });
            let mut other_subscription = spawn_subscription(&manager, id, *CLIENT);

            assert_blocked(&mut other_subscription).await;
            subscription.abort();

            assert!(
                timeout(TEST_TIMEOUT, other_subscription)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                    .is_some()
            );
        }

        #[tokio::test]
        async fn change_nothing_on_dropped_slot() {
            let (manager, store, [id]) = create_manager(Some(1)).await;

            drop(manager.join(id, *CLIENT).await.unwrap().unwrap());

            assert!(!manager.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [].into());
            assert!(manager.join(id, *CLIENT).await.unwrap().is_some());
        }
    }

    mod limit {
        use super::*;

        #[tokio::test]
        async fn reject_contract_beyond_limit() {
            let (manager, store, [id, other_id]) = create_manager(Some(1)).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            assert_eq!(
                subscribe(&manager, other_id, *CLIENT).await.err(),
                Some(SubscriptionManagerError::LimitReached(1)),
            );
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn reject_every_contract_with_zero_limit() {
            let (manager, _, [id]) = create_manager(Some(0)).await;

            assert_eq!(
                subscribe(&manager, id, *CLIENT).await.err(),
                Some(SubscriptionManagerError::LimitReached(0)),
            );
        }

        #[tokio::test]
        async fn join_stream_at_limit() {
            let (manager, _, [id]) = create_manager(Some(1)).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            assert!(subscribe(&manager, id, *CLIENT).await.unwrap().is_none());
        }

        #[tokio::test]
        async fn release_slot_on_leave() {
            let (manager, _, [id, other_id]) = create_manager(Some(1)).await;
            let _sender = subscribe(&manager, id, *CLIENT).await.unwrap();

            manager.leave(id, *CLIENT).await.unwrap();

            assert!(
                subscribe(&manager, other_id, *CLIENT)
                    .await
                    .unwrap()
                    .is_some()
            );
        }

        #[tokio::test]
        async fn release_slot_on_stream_failure() {
            let (manager, _, [id, other_id]) = create_manager(Some(1)).await;
            let sender = subscribe(&manager, id, *CLIENT).await.unwrap().unwrap();

            fail(&manager, id, *CLIENT, sender).await;

            assert!(
                subscribe(&manager, other_id, *CLIENT)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    mod consumer {
        use super::*;

        async fn panicking_consumer() -> Result<ExternalBrokerClientError, SubscriptionManagerError>
        {
            panic!("test panic")
        }

        #[tokio::test]
        async fn report_panic() {
            let (manager, _, [id]) = create_manager(None).await;

            manager
                .join(id, *CLIENT)
                .await
                .unwrap()
                .unwrap()
                .start((), panicking_consumer())
                .await
                .unwrap();

            assert!(matches!(
                timeout(TEST_TIMEOUT, manager.transient_job_processor.run())
                    .await
                    .unwrap(),
                Err(JobError::Job(message))
                    if message.starts_with("join: ") && message.contains("test panic"),
            ));
        }

        #[tokio::test]
        async fn ignore_cancellation() {
            let (manager, _, [id]) = create_manager(None).await;

            manager
                .join(id, *CLIENT)
                .await
                .unwrap()
                .unwrap()
                .start((), pending::<Result<_, SubscriptionManagerError>>())
                .await
                .unwrap();
            manager.leave(id, *CLIENT).await.unwrap();

            assert!(
                timeout(BLOCK_TIMEOUT, manager.transient_job_processor.run())
                    .await
                    .is_err()
            );
        }
    }

    mod restoration {
        use super::*;

        async fn create_subscriptions(
            store: &impl SubscriptionStore,
            subscriptions: impl IntoIterator<Item = (ContractId, ClientId, u64)>,
        ) {
            for (contract_id, client, hours) in subscriptions {
                store
                    .create(&Subscription::new(
                        client,
                        contract_id,
                        KIND,
                        sample_time() + Duration::from_hours(hours),
                    ))
                    .await
                    .unwrap();
            }
        }

        // Returns the number of started streams.
        async fn restore(manager: &Arc<SubscriptionManager<()>>) -> usize {
            let count = Cell::new(0);

            manager
                .restore(async |slot| {
                    count.set(count.get() + 1);
                    slot.start((), pending::<Result<_, SubscriptionManagerError>>())
                        .await
                })
                .await
                .unwrap();

            count.get()
        }

        #[tokio::test]
        async fn restore_nothing() {
            let (manager, ..) = create_manager::<0>(None).await;

            assert_eq!(restore(&manager).await, 0);
        }

        #[tokio::test]
        async fn restore_stream_with_start_time() {
            let (manager, store, [id]) = create_manager(None).await;

            create_subscriptions(store.as_ref(), [(id, *CLIENT, 1)]).await;

            assert_eq!(restore(&manager).await, 1);
            assert_eq!(
                read(&manager, id, *CLIENT).await,
                Ok(sample_time() + Duration::from_hours(1)),
            );
        }

        #[tokio::test]
        async fn restore_every_client_with_one_stream() {
            let (manager, store, [id]) = create_manager(Some(1)).await;

            create_subscriptions(store.as_ref(), [(id, *CLIENT, 0), (id, *OTHER_CLIENT, 1)]).await;

            assert_eq!(restore(&manager).await, 1);

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert_eq!(
                    read(&manager, id, client).await,
                    Ok(sample_time() + Duration::from_hours(1)),
                );
            }
        }

        #[tokio::test]
        async fn restore_latest_and_delete_excess_subscriptions() {
            let (manager, store, [id, other_id, latest_id]) = create_manager(Some(2)).await;

            create_subscriptions(
                store.as_ref(),
                [
                    (id, *CLIENT, 0),
                    (other_id, *CLIENT, 1),
                    (latest_id, *CLIENT, 2),
                ],
            )
            .await;

            assert_eq!(restore(&manager).await, 2);
            assert_eq!(
                stored(store.as_ref()).await,
                [(other_id, *CLIENT), (latest_id, *CLIENT)].into(),
            );
            assert_eq!(
                manager
                    .contract_ids(*CLIENT)
                    .await
                    .into_iter()
                    .collect::<BTreeSet<_>>(),
                [other_id, latest_id].into(),
            );
        }

        #[tokio::test]
        async fn delete_excess_subscriptions_of_every_client() {
            let (manager, store, [id, other_id, latest_id]) = create_manager(Some(2)).await;

            create_subscriptions(
                store.as_ref(),
                [
                    (id, *CLIENT, 0),
                    (id, *OTHER_CLIENT, 0),
                    (other_id, *CLIENT, 1),
                    (latest_id, *OTHER_CLIENT, 2),
                ],
            )
            .await;

            assert_eq!(restore(&manager).await, 2);
            assert_eq!(
                stored(store.as_ref()).await,
                [(other_id, *CLIENT), (latest_id, *OTHER_CLIENT)].into(),
            );
            assert_eq!(manager.contract_ids(*CLIENT).await, [other_id]);
            assert_eq!(manager.contract_ids(*OTHER_CLIENT).await, [latest_id]);
        }

        #[tokio::test]
        async fn ignore_other_kinds() {
            let (manager, store, [id]) = create_manager(None).await;

            store
                .create(&Subscription::new(
                    *CLIENT,
                    id,
                    SubscriptionKind::MarketDepth,
                    sample_time(),
                ))
                .await
                .unwrap();

            assert_eq!(restore(&manager).await, 0);
            assert_eq!(
                store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn delete_only_own_kind_beyond_limit() {
            for kind in SubscriptionKind::ALL {
                let (manager, store, _) = create_manager_with_every_kind(kind, Some(0)).await;

                assert_eq!(restore(&manager).await, 0);
                assert_only_kind_deleted(store.as_ref(), kind).await;
            }
        }

        #[tokio::test]
        async fn fail_and_keep_subscription_without_stream() {
            let (manager, store, [id]) = create_manager(None).await;

            create_subscriptions(store.as_ref(), [(id, *CLIENT, 0)]).await;

            assert_eq!(
                manager
                    .restore(async |_| Err(SubscriptionManagerError::Client(stream_error())))
                    .await,
                Err(SubscriptionManagerError::Client(stream_error())),
            );
            assert!(!manager.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }
    }
}
