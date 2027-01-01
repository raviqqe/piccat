//! A subscription map.

mod error;
mod shared_subscription;
mod slot;
mod stream;

use self::shared_subscription::SharedSubscription;
pub use self::{error::SubscriptionMapError, slot::SubscriptionSlot, stream::SubscriptionStream};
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

/// A subscription map.
pub struct SubscriptionMap<T> {
    kind: SubscriptionKind,
    limit: usize,
    permits: Arc<Semaphore>,
    // Entries block other contracts too. Hold these locks across slow operations instead.
    locks: ContractLockSet,
    subscriptions: HashMap<ContractId, SharedSubscription<T>>,
    store: Arc<dyn SubscriptionStore + Send + Sync>,
    transient_job_processor: Arc<TransientJobProcessor>,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl<T: Send + Sync + 'static> SubscriptionMap<T> {
    /// Creates a map.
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
    pub async fn restore<E: From<SubscriptionMapError>>(
        self: &Arc<Self>,
        start: impl AsyncFn(SubscriptionSlot<T>) -> Result<(), E>,
    ) -> Result<(), E> {
        for subscription in self
            .store
            .list(self.kind)
            .await
            .map_err(SubscriptionMapError::from)?
        {
            let contract_id = subscription.contract_id();
            let client = subscription.client();

            match self
                .join_since(contract_id, client, Some(subscription.subscribed_at()))
                .await
            {
                Ok(Some(slot)) => start(slot).await?,
                Ok(None) => {}
                Err(SubscriptionMapError::LimitReached(limit)) => {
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
                        .map_err(SubscriptionMapError::from)?;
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
    ) -> Result<Option<SubscriptionSlot<T>>, SubscriptionMapError> {
        self.join_since(contract_id, client, None).await
    }

    async fn join_since(
        self: &Arc<Self>,
        contract_id: ContractId,
        client: ClientId,
        since: Option<Timestamp>,
    ) -> Result<Option<SubscriptionSlot<T>>, SubscriptionMapError> {
        let map = self.clone();
        let lock = self.locks.lock(contract_id).await;

        // Keep the store and memory consistent on cancellation.
        let (joined, lock) = spawn(async move {
            Ok::<_, SubscriptionMapError>((map.join_stream(contract_id, client).await?, lock))
        })
        .await??;

        if joined {
            return Ok(None);
        }

        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| SubscriptionMapError::LimitReached(self.limit))?;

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
    ) -> Result<bool, SubscriptionMapError> {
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
    ) -> Result<(), SubscriptionMapError> {
        let map = self.clone();
        let lock = self.locks.lock(contract_id).await;

        if !self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.has_client(client)
            })
            .await
            .unwrap_or(false)
        {
            return Err(SubscriptionMapError::ContractNotSubscribed(contract_id));
        }

        // Keep the store and memory consistent on cancellation.
        spawn(async move {
            let _lock = lock;

            map.store.delete(contract_id, map.kind, client).await?;

            let mut stream = None;

            map.subscriptions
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

    /// Returns whether a client is subscribed to a contract.
    pub async fn is_subscribed(&self, contract_id: ContractId, client: ClientId) -> bool {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.is_subscribed(client)
            })
            .await
            .unwrap_or(false)
    }

    /// Returns IDs of contracts that a client is subscribed to.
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
    ) -> Result<U, SubscriptionMapError> {
        Ok(self
            .subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription
                    .client_stream(client)
                    .map(|result| result.map(read))
            })
            .await
            .flatten()
            .ok_or(SubscriptionMapError::ContractNotSubscribed(contract_id))??)
    }

    /// Returns a receiver of an error of a client.
    pub async fn receiver(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<watch::Receiver<Option<ExternalBrokerClientError>>, SubscriptionMapError> {
        self.subscriptions
            .read_async(&contract_id, |_, subscription| {
                subscription.client_receiver(client)
            })
            .await
            .flatten()
            .ok_or(SubscriptionMapError::ContractNotSubscribed(contract_id))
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

    fn create_map_with_limit<T: Send + Sync + 'static>(
        store: Arc<dyn SubscriptionStore + Send + Sync>,
        limit: Option<usize>,
    ) -> Arc<SubscriptionMap<T>> {
        SubscriptionMap::new(
            KIND,
            limit,
            store,
            TransientJobProcessor::new().into(),
            Arc::new(ClockTimer::new()),
        )
        .into()
    }

    async fn create_map<const N: usize>(
        limit: Option<usize>,
    ) -> (
        Arc<SubscriptionMap<()>>,
        Arc<TursoSubscriptionStore>,
        [ContractId; N],
    ) {
        let (store, ids) = create_store().await;
        let store = Arc::new(store);

        (create_map_with_limit(store.clone(), limit), store, ids)
    }

    async fn create_paused_map<const N: usize>(
        operation: SubscriptionStoreOperation,
        limit: Option<usize>,
    ) -> (
        Arc<SubscriptionMap<()>>,
        Arc<PausedSubscriptionStore>,
        [ContractId; N],
    ) {
        let (store, ids) = create_store().await;
        let store = Arc::new(PausedSubscriptionStore::new(store, operation));

        (create_map_with_limit(store.clone(), limit), store, ids)
    }

    async fn start(slot: SubscriptionSlot<()>) -> Result<StreamSender, SubscriptionMapError> {
        let (sender, receiver) = oneshot::channel();

        slot.start((), async move {
            Ok::<_, SubscriptionMapError>(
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
        map: &Arc<SubscriptionMap<()>>,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<Option<StreamSender>, SubscriptionMapError> {
        Ok(if let Some(slot) = map.join(contract_id, client).await? {
            Some(start(slot).await?)
        } else {
            None
        })
    }

    fn spawn_subscription(
        map: &Arc<SubscriptionMap<()>>,
        contract_id: ContractId,
        client: ClientId,
    ) -> JoinHandle<Result<Option<StreamSender>, SubscriptionMapError>> {
        let map = map.clone();

        spawn(async move { subscribe(&map, contract_id, client).await })
    }

    fn spawn_leave(
        map: &Arc<SubscriptionMap<()>>,
        contract_id: ContractId,
        client: ClientId,
    ) -> JoinHandle<Result<(), SubscriptionMapError>> {
        let map = map.clone();

        spawn(async move { map.leave(contract_id, client).await })
    }

    async fn read(
        map: &SubscriptionMap<()>,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<Timestamp, SubscriptionMapError> {
        map.read(contract_id, client, SubscriptionStream::subscribed_at)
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
        map: &SubscriptionMap<()>,
        contract_id: ContractId,
        client: ClientId,
        sender: StreamSender,
    ) {
        sender.send(stream_error()).unwrap();
        wait_until(async || !map.is_subscribed(contract_id, client).await).await;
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

    mod clients {
        use super::*;

        #[tokio::test]
        async fn share_stream() {
            let (map, store, [id]) = create_map(None).await;
            let sender = subscribe(&map, id, *CLIENT).await.unwrap();

            assert!(sender.is_some());
            assert!(subscribe(&map, id, *OTHER_CLIENT).await.unwrap().is_none());
            assert_eq!(
                read(&map, id, *CLIENT).await.unwrap(),
                read(&map, id, *OTHER_CLIENT).await.unwrap(),
            );

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert!(map.is_subscribed(id, client).await);
                assert_eq!(map.contract_ids(client).await, [id]);
            }

            assert_eq!(
                stored(store.as_ref()).await,
                [(id, *CLIENT), (id, *OTHER_CLIENT)].into(),
            );
        }

        #[tokio::test]
        async fn join_stream_twice() {
            let (map, _, [id]) = create_map(None).await;
            let _sender = subscribe(&map, id, *CLIENT).await.unwrap();
            let time = read(&map, id, *CLIENT).await;

            assert!(subscribe(&map, id, *CLIENT).await.unwrap().is_none());
            assert_eq!(read(&map, id, *CLIENT).await, time);
        }

        #[tokio::test]
        async fn hide_subscription_of_other_client() {
            let (map, store, [id]) = create_map(None).await;
            let _sender = subscribe(&map, id, *CLIENT).await.unwrap();
            let error = SubscriptionMapError::ContractNotSubscribed(id);

            assert!(!map.is_subscribed(id, *OTHER_CLIENT).await);
            assert_eq!(map.contract_ids(*OTHER_CLIENT).await, []);
            assert_eq!(read(&map, id, *OTHER_CLIENT).await.as_ref(), Err(&error));
            assert_eq!(
                map.receiver(id, *OTHER_CLIENT).await.err().as_ref(),
                Some(&error),
            );
            assert_eq!(map.leave(id, *OTHER_CLIENT).await, Err(error));
            assert!(map.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn end_stream_with_last_client() {
            let (map, store, [id]) = create_map(None).await;
            let sender = subscribe(&map, id, *CLIENT).await.unwrap().unwrap();

            subscribe(&map, id, *OTHER_CLIENT).await.unwrap();
            map.leave(id, *CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(!sender.is_closed());
            assert!(!map.is_subscribed(id, *CLIENT).await);
            assert!(map.is_subscribed(id, *OTHER_CLIENT).await);

            map.leave(id, *OTHER_CLIENT).await.unwrap();

            wait_until(async || sender.is_closed()).await;
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn keep_error_on_new_stream_of_other_client() {
            let (map, _, [id]) = create_map(None).await;
            let sender = subscribe(&map, id, *CLIENT).await.unwrap().unwrap();

            subscribe(&map, id, *OTHER_CLIENT).await.unwrap();
            fail(&map, id, *CLIENT, sender).await;

            assert!(!map.is_subscribed(id, *OTHER_CLIENT).await);

            let sender = subscribe(&map, id, *OTHER_CLIENT).await.unwrap();

            assert!(sender.is_some());
            assert!(map.is_subscribed(id, *OTHER_CLIENT).await);
            assert_eq!(
                read(&map, id, *CLIENT).await,
                Err(SubscriptionMapError::Client(stream_error())),
            );

            assert!(subscribe(&map, id, *CLIENT).await.unwrap().is_none());
            assert!(map.is_subscribed(id, *CLIENT).await);
        }

        #[tokio::test]
        async fn leave_after_stream_failure() {
            let (map, store, [id]) = create_map(None).await;
            let sender = subscribe(&map, id, *CLIENT).await.unwrap().unwrap();

            fail(&map, id, *CLIENT, sender).await;
            map.leave(id, *CLIENT).await.unwrap();

            assert_eq!(
                read(&map, id, *CLIENT).await,
                Err(SubscriptionMapError::ContractNotSubscribed(id)),
            );
            assert_eq!(stored(store.as_ref()).await, [].into());
        }
    }

    mod concurrency {
        use super::*;

        #[tokio::test]
        async fn subscribe_during_leave() {
            for client in [*CLIENT, *OTHER_CLIENT] {
                let (map, store, [id]) =
                    create_paused_map(SubscriptionStoreOperation::Delete, None).await;
                let _sender = subscribe(&map, id, *CLIENT).await.unwrap();
                let leave = spawn_leave(&map, id, *CLIENT);

                store.wait_pause().await;

                let mut subscription = spawn_subscription(&map, id, client);

                assert_blocked(&mut subscription).await;
                store.resume();
                leave.await.unwrap().unwrap();

                let sender = subscription.await.unwrap().unwrap();

                assert!(sender.is_some());
                assert!(map.is_subscribed(id, client).await);
                assert_eq!(stored(store.as_ref()).await, [(id, client)].into());
            }
        }

        #[tokio::test]
        async fn leave_during_subscription() {
            let (map, store, [id]) =
                create_paused_map(SubscriptionStoreOperation::Create, None).await;
            let subscription = spawn_subscription(&map, id, *CLIENT);

            store.wait_pause().await;

            let mut leave = spawn_leave(&map, id, *CLIENT);

            assert_blocked(&mut leave).await;
            store.resume();

            let _sender = subscription.await.unwrap().unwrap();

            leave.await.unwrap().unwrap();
            assert!(!map.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn start_one_stream_for_concurrent_subscriptions() {
            let (map, _, [id]) = create_map(None).await;
            let subscriptions =
                [*CLIENT, *OTHER_CLIENT].map(|client| spawn_subscription(&map, id, client));
            let mut senders = vec![];

            for subscription in subscriptions {
                senders.extend(subscription.await.unwrap().unwrap());
            }

            assert_eq!(senders.len(), 1);

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert!(map.is_subscribed(id, client).await);
            }
        }

        #[tokio::test]
        async fn use_other_contracts_with_occupied_slot() {
            let (map, _, [id, other_ids @ ..]) = create_map::<17>(None).await;
            let mut senders = vec![];

            for id in other_ids {
                senders.push(subscribe(&map, id, *CLIENT).await.unwrap());
            }

            let _slot = map.join(id, *CLIENT).await.unwrap().unwrap();

            timeout(TEST_TIMEOUT, async {
                assert_eq!(map.contract_ids(*CLIENT).await.len(), other_ids.len());

                for id in other_ids {
                    read(&map, id, *CLIENT).await.unwrap();
                    subscribe(&map, id, *OTHER_CLIENT).await.unwrap();
                    map.leave(id, *CLIENT).await.unwrap();
                }
            })
            .await
            .unwrap();
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn keep_consumer_from_changing_new_stream() {
            let (store, [id]) = create_store().await;
            let map = create_map_with_limit::<usize>(Arc::new(store), None);
            let (start_sender, start_receiver) = oneshot::channel();
            let (resume_sender, resume_receiver) = channel();
            let (end_sender, end_receiver) = oneshot::channel();
            let slot = map.join(id, *CLIENT).await.unwrap().unwrap();

            slot.start(0, {
                let map = map.clone();

                async move {
                    start_sender.send(()).unwrap();
                    // Block the thread to delay cancellation.
                    resume_receiver.recv().unwrap();
                    map.update(id, |state| *state = 42).await;
                    end_sender.send(()).unwrap();

                    pending::<Result<_, SubscriptionMapError>>().await
                }
            })
            .await
            .unwrap();
            start_receiver.await.unwrap();

            let resubscription = spawn({
                let map = map.clone();

                async move {
                    map.leave(id, *CLIENT).await.unwrap();

                    let slot = map.join(id, *OTHER_CLIENT).await.unwrap().unwrap();

                    slot.start(0, pending::<Result<_, SubscriptionMapError>>())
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
                map.read(id, *OTHER_CLIENT, |stream| *stream.state()).await,
                Ok(0),
            );
        }

        #[tokio::test]
        async fn take_start_time_after_locking_contract() {
            let (map, _, [id]) = create_map(None).await;
            let slot = map.join(id, *CLIENT).await.unwrap();
            let mut subscription = spawn_subscription(&map, id, *OTHER_CLIENT);

            assert_blocked(&mut subscription).await;

            let time = Timestamp::now();

            drop(slot);

            let _sender = subscription.await.unwrap().unwrap();

            assert!(read(&map, id, *OTHER_CLIENT).await.unwrap() >= time);
        }
    }

    mod failure_while_joining {
        use super::*;

        // Returns whether a client gets a slot.
        fn spawn_join(
            map: &Arc<SubscriptionMap<()>>,
            contract_id: ContractId,
            client: ClientId,
        ) -> JoinHandle<Result<bool, SubscriptionMapError>> {
            let map = map.clone();

            spawn(async move { Ok(map.join(contract_id, client).await?.is_some()) })
        }

        // Fails a stream of the first client while the other client is joining it.
        async fn fail_stream_while_joining<const N: usize>(
            limit: Option<usize>,
        ) -> (
            Arc<SubscriptionMap<()>>,
            Arc<PausedSubscriptionStore>,
            [ContractId; N],
            JoinHandle<Result<bool, SubscriptionMapError>>,
        ) {
            let (map, store, ids) =
                create_paused_map::<N>(SubscriptionStoreOperation::Create, limit).await;
            let id = ids[0];
            let subscription = spawn_subscription(&map, id, *CLIENT);

            store.wait_pause().await;
            store.resume();

            let sender = subscription.await.unwrap().unwrap().unwrap();
            let join = spawn_join(&map, id, *OTHER_CLIENT);

            store.wait_pause().await;
            fail(&map, id, *CLIENT, sender).await;

            (map, store, ids, join)
        }

        #[tokio::test]
        async fn return_slot() {
            let (map, store, [id], join) = fail_stream_while_joining(None).await;

            store.resume();

            assert_eq!(join.await.unwrap(), Ok(true));
            assert!(!map.is_subscribed(id, *OTHER_CLIENT).await);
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
            let (map, store, [id, other_id], join) = fail_stream_while_joining(Some(1)).await;
            let _slot = map.join(other_id, *CLIENT).await.unwrap().unwrap();

            store.resume();

            assert_eq!(
                join.await.unwrap(),
                Err(SubscriptionMapError::LimitReached(1)),
            );
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn keep_subscription_of_client_with_earlier_error() {
            let (map, store, [id]) =
                create_paused_map(SubscriptionStoreOperation::Create, None).await;
            let subscribe = async |client| {
                let subscription = spawn_subscription(&map, id, client);

                store.wait_pause().await;
                store.resume();
                subscription.await.unwrap().unwrap()
            };

            fail(&map, id, *CLIENT, subscribe(*CLIENT).await.unwrap()).await;

            let sender = subscribe(*OTHER_CLIENT).await.unwrap();
            let join = spawn_join(&map, id, *CLIENT);

            store.wait_pause().await;
            fail(&map, id, *OTHER_CLIENT, sender).await;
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
            let (map, store, [id]) =
                create_paused_map(SubscriptionStoreOperation::Create, None).await;
            let slot = map.join(id, *CLIENT).await.unwrap().unwrap();
            let start = spawn(slot.start((), async {
                pending::<Result<_, SubscriptionMapError>>().await
            }));

            store.wait_pause().await;
            start.abort();
            assert!(start.await.unwrap_err().is_cancelled());
            store.resume();

            wait_until(async || map.is_subscribed(id, *CLIENT).await).await;
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn finish_joining_stream() {
            let (map, store, [id]) =
                create_paused_map(SubscriptionStoreOperation::Create, None).await;
            let subscription = spawn_subscription(&map, id, *CLIENT);

            store.wait_pause().await;
            store.resume();

            let _sender = subscription.await.unwrap().unwrap();
            let subscription = spawn_subscription(&map, id, *OTHER_CLIENT);

            store.wait_pause().await;
            subscription.abort();
            assert!(subscription.await.unwrap_err().is_cancelled());
            store.resume();

            wait_until(async || map.is_subscribed(id, *OTHER_CLIENT).await).await;
            assert_eq!(
                stored(store.as_ref()).await,
                [(id, *CLIENT), (id, *OTHER_CLIENT)].into(),
            );
        }

        #[tokio::test]
        async fn finish_leave() {
            let (map, store, [id]) =
                create_paused_map(SubscriptionStoreOperation::Delete, None).await;
            let _sender = subscribe(&map, id, *CLIENT).await.unwrap();
            let leave = spawn_leave(&map, id, *CLIENT);

            store.wait_pause().await;
            leave.abort();
            assert!(leave.await.unwrap_err().is_cancelled());
            store.resume();

            wait_until(async || !map.is_subscribed(id, *CLIENT).await).await;
            assert_eq!(stored(store.as_ref()).await, [].into());
        }

        #[tokio::test]
        async fn unlock_contract_during_opening_of_stream() {
            let (map, _, [id]) = create_map(None).await;
            let subscription = spawn({
                let map = map.clone();

                async move {
                    let _slot = map.join(id, *CLIENT).await.unwrap().unwrap();

                    pending::<()>().await;
                }
            });
            let mut other_subscription = spawn_subscription(&map, id, *OTHER_CLIENT);

            assert_blocked(&mut other_subscription).await;
            subscription.abort();

            assert!(
                timeout(TEST_TIMEOUT, other_subscription)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                    .is_some(),
            );
        }

        #[tokio::test]
        async fn change_nothing_on_dropped_slot() {
            let (map, store, [id]) = create_map(Some(1)).await;

            drop(map.join(id, *CLIENT).await.unwrap().unwrap());

            assert!(!map.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [].into());
            assert!(map.join(id, *OTHER_CLIENT).await.unwrap().is_some());
        }
    }

    mod limit {
        use super::*;

        #[tokio::test]
        async fn reject_contract_beyond_limit() {
            let (map, store, [id, other_id]) = create_map(Some(1)).await;
            let _sender = subscribe(&map, id, *CLIENT).await.unwrap();

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert_eq!(
                    subscribe(&map, other_id, client).await.err(),
                    Some(SubscriptionMapError::LimitReached(1)),
                );
            }

            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }

        #[tokio::test]
        async fn reject_every_contract_with_zero_limit() {
            let (map, _, [id]) = create_map(Some(0)).await;

            assert_eq!(
                subscribe(&map, id, *CLIENT).await.err(),
                Some(SubscriptionMapError::LimitReached(0)),
            );
        }

        #[tokio::test]
        async fn join_stream_at_limit() {
            let (map, _, [id]) = create_map(Some(1)).await;
            let _sender = subscribe(&map, id, *CLIENT).await.unwrap();

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert!(subscribe(&map, id, client).await.unwrap().is_none());
            }
        }

        #[tokio::test]
        async fn release_slot_with_last_client() {
            let (map, _, [id, other_id]) = create_map(Some(1)).await;
            let _sender = subscribe(&map, id, *CLIENT).await.unwrap();

            subscribe(&map, id, *OTHER_CLIENT).await.unwrap();
            map.leave(id, *CLIENT).await.unwrap();

            assert_eq!(
                subscribe(&map, other_id, *CLIENT).await.err(),
                Some(SubscriptionMapError::LimitReached(1)),
            );

            map.leave(id, *OTHER_CLIENT).await.unwrap();

            assert!(subscribe(&map, other_id, *CLIENT).await.unwrap().is_some());
        }

        #[tokio::test]
        async fn release_slot_on_stream_failure() {
            let (map, _, [id, other_id]) = create_map(Some(1)).await;
            let sender = subscribe(&map, id, *CLIENT).await.unwrap().unwrap();

            fail(&map, id, *CLIENT, sender).await;

            assert!(subscribe(&map, other_id, *CLIENT).await.unwrap().is_some());
        }
    }

    mod consumer {
        use super::*;

        async fn panicking_consumer() -> Result<ExternalBrokerClientError, SubscriptionMapError> {
            panic!("test panic")
        }

        #[tokio::test]
        async fn report_panic() {
            let (map, _, [id]) = create_map(None).await;

            map.join(id, *CLIENT)
                .await
                .unwrap()
                .unwrap()
                .start((), panicking_consumer())
                .await
                .unwrap();

            assert!(matches!(
                timeout(TEST_TIMEOUT, map.transient_job_processor.run())
                    .await
                    .unwrap(),
                Err(JobError::Job(message))
                    if message.starts_with("join: ") && message.contains("test panic"),
            ));
        }

        #[tokio::test]
        async fn ignore_cancellation() {
            let (map, _, [id]) = create_map(None).await;

            map.join(id, *CLIENT)
                .await
                .unwrap()
                .unwrap()
                .start((), pending::<Result<_, SubscriptionMapError>>())
                .await
                .unwrap();
            map.leave(id, *CLIENT).await.unwrap();

            assert!(
                timeout(BLOCK_TIMEOUT, map.transient_job_processor.run())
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
        async fn restore(map: &Arc<SubscriptionMap<()>>) -> usize {
            let count = Cell::new(0);

            map.restore(async |slot| {
                count.set(count.get() + 1);
                slot.start((), pending::<Result<_, SubscriptionMapError>>())
                    .await
            })
            .await
            .unwrap();

            count.get()
        }

        #[tokio::test]
        async fn restore_nothing() {
            let (map, ..) = create_map::<0>(None).await;

            assert_eq!(restore(&map).await, 0);
        }

        #[tokio::test]
        async fn restore_every_client_with_one_stream() {
            let (map, store, [id]) = create_map(Some(1)).await;

            create_subscriptions(store.as_ref(), [(id, *CLIENT, 0), (id, *OTHER_CLIENT, 1)]).await;

            assert_eq!(restore(&map).await, 1);

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert_eq!(
                    read(&map, id, client).await,
                    Ok(sample_time() + Duration::from_hours(1)),
                );
            }
        }

        #[tokio::test]
        async fn restore_latest_and_delete_excess_subscriptions() {
            let (map, store, [id, other_id, latest_id]) = create_map(Some(2)).await;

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

            assert_eq!(restore(&map).await, 2);
            assert_eq!(
                stored(store.as_ref()).await,
                [(other_id, *CLIENT), (latest_id, *OTHER_CLIENT)].into(),
            );
            assert_eq!(map.contract_ids(*CLIENT).await, [other_id]);
            assert_eq!(map.contract_ids(*OTHER_CLIENT).await, [latest_id]);
        }

        #[tokio::test]
        async fn ignore_other_kinds() {
            let (map, store, [id]) = create_map(None).await;

            store
                .create(&Subscription::new(
                    *CLIENT,
                    id,
                    SubscriptionKind::MarketDepth,
                    sample_time(),
                ))
                .await
                .unwrap();

            assert_eq!(restore(&map).await, 0);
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
        async fn fail_and_keep_subscription_without_stream() {
            let (map, store, [id]) = create_map(None).await;

            create_subscriptions(store.as_ref(), [(id, *CLIENT, 0)]).await;

            assert_eq!(
                map.restore(async |_| Err(SubscriptionMapError::Client(stream_error())))
                    .await,
                Err(SubscriptionMapError::Client(stream_error())),
            );
            assert!(!map.is_subscribed(id, *CLIENT).await);
            assert_eq!(stored(store.as_ref()).await, [(id, *CLIENT)].into());
        }
    }
}
