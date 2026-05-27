//! A timer.

mod clock;
#[cfg(any(test, feature = "test"))]
mod stub;

pub use self::clock::ClockTimer;
#[cfg(any(test, feature = "test"))]
pub use self::stub::StubTimer;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::time::Duration;

/// A timer.
#[async_trait]
pub trait Timer {
    /// Returns the current time.
    async fn now(&self) -> DateTime<Utc>;

    /// Sleeps for the given duration.
    async fn sleep(&self, duration: Duration);
}
