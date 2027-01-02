//! A contract subscription.

use super::SubscriptionStream;
use crate::{ClientId, external_broker_client::ExternalBrokerClientError};
use alloc::collections::BTreeMap;
use tokio::sync::watch;

/// A contract subscription.
pub struct ContractSubscription<T> {
    clients: BTreeMap<ClientId, watch::Sender<Option<ExternalBrokerClientError>>>,
    stream: Option<SubscriptionStream<T>>,
}

impl<T> ContractSubscription<T> {
    /// Returns a stream.
    pub const fn stream(&self) -> Option<&SubscriptionStream<T>> {
        self.stream.as_ref()
    }

    /// Returns a mutable stream.
    pub const fn stream_mut(&mut self) -> Option<&mut SubscriptionStream<T>> {
        self.stream.as_mut()
    }

    /// Returns a stream of a client.
    pub fn client_stream(
        &self,
        client: ClientId,
    ) -> Option<Result<&SubscriptionStream<T>, ExternalBrokerClientError>> {
        self.clients
            .get(&client)
            .and_then(|sender| match &*sender.borrow() {
                Some(error) => Some(Err(error.clone())),
                None => self.stream().map(Ok),
            })
    }

    /// Returns a receiver of an error of a client.
    pub fn client_receiver(
        &self,
        client: ClientId,
    ) -> Option<watch::Receiver<Option<ExternalBrokerClientError>>> {
        self.clients.get(&client).map(watch::Sender::subscribe)
    }

    /// Returns whether a client is subscribed.
    pub fn is_subscribed(&self, client: ClientId) -> bool {
        matches!(self.client_stream(client), Some(Ok(_)))
    }

    /// Returns whether a client is present.
    pub fn has_client(&self, client: ClientId) -> bool {
        self.clients.contains_key(&client)
    }

    /// Returns whether no client is present.
    pub const fn is_empty(&self) -> bool {
        self.clients.is_empty()
    }

    /// Sets a stream.
    pub fn set_stream(&mut self, stream: SubscriptionStream<T>) {
        self.stream = Some(stream);
    }

    /// Adds a client if there is a stream, and returns whether it is added.
    pub fn add_client(&mut self, client: ClientId) -> bool {
        if self.stream.is_some() {
            self.clients.insert(client, watch::Sender::new(None));
        }

        self.stream.is_some()
    }

    /// Removes a client, and returns its stream if unused.
    pub fn remove_client(&mut self, client: ClientId) -> Option<SubscriptionStream<T>> {
        self.clients.remove(&client);

        if self
            .clients
            .values()
            .all(|sender| sender.borrow().is_some())
        {
            self.stream.take()
        } else {
            None
        }
    }

    /// Removes a stream and sets an error for its clients.
    pub fn fail(&mut self, error: &ExternalBrokerClientError) {
        for sender in self.clients.values() {
            sender.send_if_modified(|current| {
                current.is_none() && {
                    *current = Some(error.clone());
                    true
                }
            });
        }

        self.stream = None;
    }
}

impl<T> Default for ContractSubscription<T> {
    fn default() -> Self {
        Self {
            clients: Default::default(),
            stream: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{CLIENT, OTHER_CLIENT, sample_time};
    use alloc::sync::Arc;
    use core::future::pending;
    use tokio::{sync::Semaphore, task::JoinHandle};
    use tokio_util::task::TaskTracker;

    fn create_stream(semaphore: &Arc<Semaphore>) -> (SubscriptionStream<()>, JoinHandle<()>) {
        let tracker = TaskTracker::new();
        let handle = tracker.spawn(pending());

        (
            SubscriptionStream::new(
                (),
                sample_time(),
                handle.abort_handle(),
                tracker,
                semaphore.clone().try_acquire_owned().unwrap(),
            ),
            handle,
        )
    }

    fn create_subscription(
        semaphore: &Arc<Semaphore>,
        clients: &[ClientId],
    ) -> (ContractSubscription<()>, JoinHandle<()>) {
        let (stream, handle) = create_stream(semaphore);
        let mut subscription = ContractSubscription::default();

        subscription.set_stream(stream);

        for &client in clients {
            subscription.add_client(client);
        }

        (subscription, handle)
    }

    #[tokio::test]
    async fn create() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (subscription, _) = create_subscription(&semaphore, &[*CLIENT]);

        assert!(subscription.is_subscribed(*CLIENT));
        assert_eq!(
            subscription
                .client_stream(*CLIENT)
                .unwrap()
                .unwrap()
                .subscribed_at(),
            sample_time(),
        );
        assert_eq!(
            *subscription.client_receiver(*CLIENT).unwrap().borrow(),
            None,
        );
        assert_eq!(semaphore.available_permits(), 0);
    }

    #[test]
    fn create_empty() {
        let subscription = ContractSubscription::<()>::default();

        assert!(subscription.is_empty());
        assert!(subscription.stream().is_none());
        assert!(!subscription.is_subscribed(*CLIENT));
    }

    #[tokio::test]
    async fn add_client() {
        let (subscription, _) = create_subscription(&Semaphore::new(1).into(), &[*CLIENT]);

        assert!(subscription.is_subscribed(*CLIENT));
        assert!(!subscription.has_client(*OTHER_CLIENT));
        assert!(!subscription.is_subscribed(*OTHER_CLIENT));
        assert!(subscription.client_receiver(*OTHER_CLIENT).is_none());
    }

    #[test]
    fn add_no_client_without_stream() {
        let mut subscription = ContractSubscription::<()>::default();

        assert!(!subscription.add_client(*CLIENT));
        assert!(subscription.is_empty());
    }

    #[tokio::test]
    async fn fail() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (mut subscription, handle) = create_subscription(&semaphore, &[*CLIENT]);
        let receiver = subscription.client_receiver(*CLIENT).unwrap();
        let error = ExternalBrokerClientError::new("foo");

        subscription.fail(&error);

        assert!(!subscription.is_subscribed(*CLIENT));
        assert_eq!(
            subscription.client_stream(*CLIENT).unwrap().err(),
            Some(error.clone()),
        );
        assert_eq!(*receiver.borrow(), Some(error));
        assert_eq!(semaphore.available_permits(), 1);
        assert!(handle.await.unwrap_err().is_cancelled());
        assert!(subscription.stream().is_none());
    }

    #[tokio::test]
    async fn fail_every_client() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (mut subscription, _) = create_subscription(&semaphore, &[*CLIENT, *OTHER_CLIENT]);
        let error = ExternalBrokerClientError::new("foo");

        subscription.fail(&error);

        assert_eq!(semaphore.available_permits(), 1);

        for client in [*CLIENT, *OTHER_CLIENT] {
            assert!(subscription.has_client(client));
            assert_eq!(
                subscription.client_stream(client).unwrap().err(),
                Some(error.clone()),
            );
        }
    }

    #[tokio::test]
    async fn keep_first_error_of_client() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (mut subscription, _) = create_subscription(&semaphore, &[*CLIENT]);

        subscription.fail(&ExternalBrokerClientError::new("foo"));
        subscription.set_stream(create_stream(&semaphore).0);
        subscription.add_client(*OTHER_CLIENT);

        assert!(subscription.is_subscribed(*OTHER_CLIENT));

        subscription.fail(&ExternalBrokerClientError::new("bar"));

        for (client, message) in [(*CLIENT, "foo"), (*OTHER_CLIENT, "bar")] {
            assert_eq!(
                subscription.client_stream(client).unwrap().err(),
                Some(ExternalBrokerClientError::new(message)),
            );
        }
    }

    #[tokio::test]
    async fn close_receiver_on_drop() {
        let (subscription, _) = create_subscription(&Semaphore::new(1).into(), &[*CLIENT]);
        let receiver = subscription.client_receiver(*CLIENT).unwrap();

        drop(subscription);

        assert!(receiver.has_changed().is_err());
    }

    #[tokio::test]
    async fn close_receiver_on_removal_of_client() {
        let (mut subscription, _) =
            create_subscription(&Semaphore::new(1).into(), &[*CLIENT, *OTHER_CLIENT]);
        let receiver = subscription.client_receiver(*CLIENT).unwrap();
        let other_receiver = subscription.client_receiver(*OTHER_CLIENT).unwrap();

        subscription.remove_client(*CLIENT);

        assert!(receiver.has_changed().is_err());
        assert!(other_receiver.has_changed().is_ok());
    }

    #[tokio::test]
    async fn end_stream() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (mut subscription, handle) = create_subscription(&semaphore, &[*CLIENT]);

        subscription.remove_client(*CLIENT).unwrap().stop().await;

        assert_eq!(semaphore.available_permits(), 1);
        assert!(handle.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn end_stream_with_last_client() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (mut subscription, handle) = create_subscription(&semaphore, &[*CLIENT, *OTHER_CLIENT]);

        subscription.remove_client(*CLIENT);

        assert!(subscription.is_subscribed(*OTHER_CLIENT));
        assert_eq!(semaphore.available_permits(), 0);

        subscription.remove_client(*OTHER_CLIENT);

        assert!(subscription.is_empty());
        assert!(subscription.stream().is_none());
        assert_eq!(semaphore.available_permits(), 1);
        assert!(handle.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn end_stream_with_only_failed_clients_left() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (mut subscription, _) = create_subscription(&semaphore, &[*CLIENT]);

        subscription.fail(&ExternalBrokerClientError::new("foo"));
        subscription.set_stream(create_stream(&semaphore).0);
        subscription.add_client(*OTHER_CLIENT);
        subscription.remove_client(*OTHER_CLIENT);

        assert!(!subscription.is_empty());
        assert!(subscription.stream().is_none());
        assert_eq!(semaphore.available_permits(), 1);
    }
}
