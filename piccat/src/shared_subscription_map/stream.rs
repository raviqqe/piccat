//! A subscription stream.

use jiff::Timestamp;
use tokio::{sync::OwnedSemaphorePermit, task::AbortHandle};
use tokio_util::task::TaskTracker;

/// A subscription stream.
pub struct SubscriptionStream<T> {
    state: T,
    subscribed_at: Timestamp,
    handle: AbortHandle,
    tracker: TaskTracker,
    _permit: OwnedSemaphorePermit,
}

impl<T> SubscriptionStream<T> {
    /// Creates a subscription stream with a consumer spawned on a tracker.
    pub const fn new(
        state: T,
        subscribed_at: Timestamp,
        handle: AbortHandle,
        tracker: TaskTracker,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            state,
            subscribed_at,
            handle,
            tracker,
            _permit: permit,
        }
    }

    /// Returns a state.
    pub const fn state(&self) -> &T {
        &self.state
    }

    /// Returns a mutable state.
    pub const fn state_mut(&mut self) -> &mut T {
        &mut self.state
    }

    /// Returns a start time.
    pub const fn subscribed_at(&self) -> Timestamp {
        self.subscribed_at
    }

    /// Stops a stream, and waits until its consumer ends.
    pub async fn stop(self) {
        self.handle.abort();
        self.tracker.close();
        self.tracker.wait().await;
    }
}

impl<T> Drop for SubscriptionStream<T> {
    fn drop(&mut self) {
        self.handle.abort();
    }
}
