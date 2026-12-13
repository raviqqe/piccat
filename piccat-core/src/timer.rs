//! A timer.

mod clock;
#[cfg(any(test, feature = "test"))]
mod stub;

pub use self::clock::ClockTimer;
#[cfg(any(test, feature = "test"))]
pub use self::stub::StubTimer;
use async_trait::async_trait;
use core::time::Duration;
use jiff::Timestamp;

/// A timer.
#[async_trait]
pub trait Timer {
    /// Returns the current time.
    async fn now(&self) -> Timestamp;

    /// Sleeps for the given duration.
    async fn sleep(&self, duration: Duration);
}
