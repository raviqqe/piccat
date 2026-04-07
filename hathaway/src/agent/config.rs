//! An agent configuration.

use tokio::time::Duration;

/// An agent configuration.
#[derive(Clone, Debug)]
pub struct AgentConfig {
    error_backoff: Duration,
}

impl AgentConfig {
    /// Creates a configuration.
    pub const fn new(error_backoff: Duration) -> Self {
        Self { error_backoff }
    }

    /// Returns an error backoff duration.
    pub const fn error_backoff(&self) -> Duration {
        self.error_backoff
    }
}
