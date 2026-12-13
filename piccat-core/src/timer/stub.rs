use super::Timer;
use async_trait::async_trait;
use core::time::Duration;
use jiff::Timestamp;
use tokio::sync::Mutex;

/// A stub timer.
#[derive(Debug)]
pub struct StubTimer {
    times: Mutex<Vec<Timestamp>>,
    sleep_durations: Mutex<Vec<Duration>>,
}

impl StubTimer {
    /// Creates a stub timer.
    pub fn new(times: Vec<Timestamp>) -> Self {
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
    async fn now(&self) -> Timestamp {
        let mut times = self.times.lock().await;

        if times.is_empty() {
            Timestamp::now()
        } else {
            times.remove(0)
        }
    }

    async fn sleep(&self, duration: Duration) {
        self.sleep_durations.lock().await.push(duration);
    }
}
