use super::Timer;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::time::Duration;
use tokio::sync::Mutex;

/// A stub timer.
#[derive(Debug)]
pub struct StubTimer {
    times: Mutex<Vec<DateTime<Utc>>>,
    sleep_durations: Mutex<Vec<Duration>>,
}

impl StubTimer {
    /// Creates a stub timer.
    pub fn new(times: Vec<DateTime<Utc>>) -> Self {
        Self {
            times: Mutex::new(times),
            sleep_durations: Mutex::new(vec![]),
        }
    }

    /// Returns the recorded sleep durations.
    pub async fn sleep_durations(&self) -> Vec<Duration> {
        self.sleep_durations.lock().await.clone()
    }
}

#[async_trait]
impl Timer for StubTimer {
    async fn now(&self) -> DateTime<Utc> {
        let mut times = self.times.lock().await;

        if times.is_empty() {
            Utc::now()
        } else {
            times.remove(0)
        }
    }

    async fn sleep(&self, duration: Duration) {
        self.sleep_durations.lock().await.push(duration);
    }
}
