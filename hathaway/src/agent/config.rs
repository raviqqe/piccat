//! Trading agent configuration.

use rust_decimal::Decimal;
use tokio::time::Duration;

/// Configuration for the trading agent.
#[derive(Clone, Debug)]
pub struct AgentConfig {
    min_cash_reserve_ratio: Decimal,
    max_position_ratio: Decimal,
    error_backoff: Duration,
}

impl AgentConfig {
    /// Creates a configuration.
    pub const fn new(
        min_cash_reserve_ratio: Decimal,
        max_position_ratio: Decimal,
        error_backoff: Duration,
    ) -> Self {
        Self {
            min_cash_reserve_ratio,
            max_position_ratio,
            error_backoff,
        }
    }

    /// Returns the minimum cash reserve ratio.
    pub const fn min_cash_reserve_ratio(&self) -> Decimal {
        self.min_cash_reserve_ratio
    }

    /// Returns the maximum position ratio.
    pub const fn max_position_ratio(&self) -> Decimal {
        self.max_position_ratio
    }

    /// Returns the error backoff duration.
    pub const fn error_backoff(&self) -> Duration {
        self.error_backoff
    }
}
