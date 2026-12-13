use super::Timer;
use async_trait::async_trait;
use core::time::Duration;
use jiff::Timestamp;
use tokio::time::sleep;

/// A timer by the system clock.
pub struct ClockTimer {}

impl ClockTimer {
    /// Creates a timer.
    pub const fn new() -> Self {
        Self {}
    }
}

#[async_trait]
impl Timer for ClockTimer {
    async fn now(&self) -> Timestamp {
        Timestamp::now()
    }

    async fn sleep(&self, duration: Duration) {
        sleep(duration).await;
    }
}

impl Default for ClockTimer {
    fn default() -> Self {
        Self::new()
    }
}
