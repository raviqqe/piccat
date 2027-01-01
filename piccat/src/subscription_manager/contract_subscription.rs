//! A contract subscription.

use super::SubscriptionStream;
use crate::external_broker_client::ExternalBrokerClientError;
use tokio::sync::watch;

/// A contract subscription.
pub struct ContractSubscription<T> {
    sender: watch::Sender<Option<ExternalBrokerClientError>>,
    stream: Option<SubscriptionStream<T>>,
}

impl<T> ContractSubscription<T> {
    /// Creates a subscription.
    pub fn new(stream: SubscriptionStream<T>) -> Self {
        Self {
            sender: watch::Sender::new(None),
            stream: Some(stream),
        }
    }

    /// Returns a stream.
    pub fn stream(&self) -> Option<Result<&SubscriptionStream<T>, ExternalBrokerClientError>> {
        match &*self.sender.borrow() {
            Some(error) => Some(Err(error.clone())),
            None => self.stream.as_ref().map(Ok),
        }
    }

    /// Returns a mutable stream.
    pub const fn stream_mut(&mut self) -> Option<&mut SubscriptionStream<T>> {
        self.stream.as_mut()
    }

    /// Returns a receiver of an error.
    pub fn receiver(&self) -> watch::Receiver<Option<ExternalBrokerClientError>> {
        self.sender.subscribe()
    }

    /// Returns whether a contract is subscribed.
    pub const fn is_subscribed(&self) -> bool {
        self.stream.is_some()
    }

    /// Removes a stream and sets an error.
    pub fn fail(&mut self, error: &ExternalBrokerClientError) {
        self.sender.send_replace(Some(error.clone()));
        self.stream = None;
    }

    /// Converts a subscription into a stream.
    pub fn into_stream(self) -> Option<SubscriptionStream<T>> {
        self.stream
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::sample_time;
    use alloc::sync::Arc;
    use core::future::pending;
    use tokio::{sync::Semaphore, task::JoinHandle};
    use tokio_util::task::TaskTracker;

    fn create_subscription(
        semaphore: &Arc<Semaphore>,
    ) -> (ContractSubscription<()>, JoinHandle<()>) {
        let tracker = TaskTracker::new();
        let handle = tracker.spawn(pending());

        (
            ContractSubscription::new(SubscriptionStream::new(
                (),
                sample_time(),
                handle.abort_handle(),
                tracker,
                semaphore.clone().try_acquire_owned().unwrap(),
            )),
            handle,
        )
    }

    #[tokio::test]
    async fn create() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (subscription, _) = create_subscription(&semaphore);

        assert!(subscription.is_subscribed());
        assert_eq!(
            subscription.stream().unwrap().unwrap().subscribed_at(),
            sample_time(),
        );
        assert_eq!(*subscription.receiver().borrow(), None);
        assert_eq!(semaphore.available_permits(), 0);
    }

    #[tokio::test]
    async fn fail() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (mut subscription, handle) = create_subscription(&semaphore);
        let receiver = subscription.receiver();
        let error = ExternalBrokerClientError::new("foo");

        subscription.fail(&error);

        assert!(!subscription.is_subscribed());
        assert!(subscription.stream_mut().is_none());
        assert_eq!(subscription.stream().unwrap().err(), Some(error.clone()));
        assert_eq!(*receiver.borrow(), Some(error));
        assert_eq!(semaphore.available_permits(), 1);
        assert!(handle.await.unwrap_err().is_cancelled());
        assert!(subscription.into_stream().is_none());
    }

    #[tokio::test]
    async fn close_receiver_on_drop() {
        let (subscription, _) = create_subscription(&Semaphore::new(1).into());
        let receiver = subscription.receiver();

        drop(subscription);

        assert!(receiver.has_changed().is_err());
    }

    #[tokio::test]
    async fn end_stream() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (subscription, handle) = create_subscription(&semaphore);

        subscription.into_stream().unwrap().stop().await;

        assert_eq!(semaphore.available_permits(), 1);
        assert!(handle.await.unwrap_err().is_cancelled());
    }
}
