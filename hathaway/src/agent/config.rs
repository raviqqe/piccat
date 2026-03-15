//! Trading agent configuration.

use rust_decimal::Decimal;
use tokio::time::Duration;

/// Configuration for the trading agent.
#[derive(Clone, Debug)]
pub struct AgentConfig {
    minimum_cash_reserve_ratio: Decimal,
    maximum_position_ratio: Decimal,
    cycle_interval: Duration,
    error_backoff: Duration,
}

impl AgentConfig {
    /// Creates a configuration.
    pub const fn new(
        minimum_cash_reserve_ratio: Decimal,
        maximum_position_ratio: Decimal,
        cycle_interval: Duration,
        error_backoff: Duration,
    ) -> Self {
        Self {
            minimum_cash_reserve_ratio,
            maximum_position_ratio,
            cycle_interval,
            error_backoff,
        }
    }

    /// Returns the minimum cash reserve ratio.
    pub const fn minimum_cash_reserve_ratio(&self) -> Decimal {
        self.minimum_cash_reserve_ratio
    }

    /// Returns the maximum position ratio.
    pub const fn maximum_position_ratio(&self) -> Decimal {
        self.maximum_position_ratio
    }

    /// Returns the cycle interval.
    pub const fn cycle_interval(&self) -> Duration {
        self.cycle_interval
    }

    /// Returns the error backoff duration.
    pub const fn error_backoff(&self) -> Duration {
        self.error_backoff
    }
}
