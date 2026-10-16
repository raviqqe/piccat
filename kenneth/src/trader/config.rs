//! A trader configuration.

use core::{num::NonZeroU32, time::Duration};
use mafty::RiskLimit;

/// A trader configuration.
#[derive(Clone, Copy, Debug)]
pub struct TraderConfig {
    bar_interval: Duration,
    bar_count: NonZeroU32,
    poll_interval: Duration,
    risk_limit: RiskLimit,
}

impl TraderConfig {
    /// Creates a configuration.
    pub const fn new(
        bar_interval: Duration,
        bar_count: NonZeroU32,
        poll_interval: Duration,
        risk_limit: RiskLimit,
    ) -> Self {
        Self {
            bar_interval,
            bar_count,
            poll_interval,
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

    /// Returns a polling interval.
    pub const fn poll_interval(&self) -> Duration {
        self.poll_interval
    }

    /// Returns a risk limit.
    pub const fn risk_limit(&self) -> &RiskLimit {
        &self.risk_limit
    }
}
