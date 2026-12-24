//! A trader configuration.

use core::{num::NonZeroU32, time::Duration};
use piccat_core::RiskLimit;

/// A trader configuration.
#[derive(Clone, Copy, Debug)]
pub struct TraderConfig {
    bar_interval: Duration,
    bar_count: NonZeroU32,
    poll_interval: Duration,
    order_timeout: Duration,
    submission_cooldown: Duration,
    max_submission_cooldown: Duration,
    risk_limit: RiskLimit,
}

impl TraderConfig {
    /// Creates a configuration.
    pub const fn new(
        bar_interval: Duration,
        bar_count: NonZeroU32,
        poll_interval: Duration,
        order_timeout: Duration,
        submission_cooldown: Duration,
        max_submission_cooldown: Duration,
        risk_limit: RiskLimit,
    ) -> Self {
        Self {
            bar_interval,
            bar_count,
            poll_interval,
            order_timeout,
            submission_cooldown,
            max_submission_cooldown,
            risk_limit,
        }
    }

    /// Returns a bar interval.
    pub const fn bar_interval(&self) -> Duration {
        self.bar_interval
    }

    /// Returns a maximum number of bars passed to an algorithm.
    pub const fn bar_count(&self) -> NonZeroU32 {
        self.bar_count
    }

    /// Returns a polling interval of pending orders, retries, and broken bar streams.
    pub const fn poll_interval(&self) -> Duration {
        self.poll_interval
    }

    /// Returns a timeout of a pending order and its cancellation.
    pub const fn order_timeout(&self) -> Duration {
        self.order_timeout
    }

    /// Returns a cooldown after an order submission failure or timeout.
    pub const fn submission_cooldown(&self) -> Duration {
        self.submission_cooldown
    }

    /// Returns a maximum cooldown after consecutive order submission failures or timeouts.
    pub const fn max_submission_cooldown(&self) -> Duration {
        self.max_submission_cooldown
    }

    /// Returns a risk limit.
    pub const fn risk_limit(&self) -> &RiskLimit {
        &self.risk_limit
    }
}
