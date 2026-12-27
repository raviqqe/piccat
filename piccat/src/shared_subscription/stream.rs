//! A subscription stream.

use jiff::Timestamp;
use tokio::{sync::OwnedSemaphorePermit, task::AbortHandle};

/// A subscription stream.
pub struct SubscriptionStream<T> {
    state: T,
    subscribed_at: Timestamp,
    handle: AbortHandle,
    _permit: OwnedSemaphorePermit,
}

impl<T> SubscriptionStream<T> {
    /// Creates a subscription stream.
    pub const fn new(
        state: T,
        subscribed_at: Timestamp,
        handle: AbortHandle,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            state,
            subscribed_at,
            handle,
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
}

impl<T> Drop for SubscriptionStream<T> {
    fn drop(&mut self) {
        self.handle.abort();
    }
}
