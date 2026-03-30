//! Trading agent configuration.

use alloc::vec::Vec;
use rust_decimal::Decimal;
use tokio::time::Duration;

/// Configuration for a trading agent.
#[derive(Clone, Debug)]
pub struct AgentConfig {
    symbols: Vec<String>,
    currency: String,
    exchange: String,
    min_cash_reserve_ratio: Decimal,
    max_position_ratio: Decimal,
    min_cycle_interval: Duration,
    error_backoff: Duration,
    min_rationale_length: usize,
    min_risk_assessment_length: usize,
}

impl AgentConfig {
    /// Creates a configuration.
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        symbols: Vec<String>,
        currency: String,
        exchange: String,
        min_cash_reserve_ratio: Decimal,
        max_position_ratio: Decimal,
        min_cycle_interval: Duration,
        error_backoff: Duration,
        min_rationale_length: usize,
        min_risk_assessment_length: usize,
    ) -> Self {
        Self {
            symbols,
            currency,
            exchange,
            min_cash_reserve_ratio,
            max_position_ratio,
            min_cycle_interval,
            error_backoff,
            min_rationale_length,
            min_risk_assessment_length,
        }
    }

    /// Returns symbols.
    pub fn symbols(&self) -> &[String] {
        &self.symbols
    }

    /// Returns a currency.
    pub fn currency(&self) -> &str {
        &self.currency
    }

    /// Returns an exchange.
    pub fn exchange(&self) -> &str {
        &self.exchange
    }

    /// Returns a minimum cash reserve ratio.
    pub const fn min_cash_reserve_ratio(&self) -> Decimal {
        self.min_cash_reserve_ratio
    }

    /// Returns a maximum position ratio.
    pub const fn max_position_ratio(&self) -> Decimal {
        self.max_position_ratio
    }

    /// Returns a minimum cycle interval.
    pub const fn min_cycle_interval(&self) -> Duration {
        self.min_cycle_interval
    }

    /// Returns an error backoff duration.
    pub const fn error_backoff(&self) -> Duration {
        self.error_backoff
    }

    /// Returns a minimum rationale length in characters.
    pub const fn min_rationale_length(&self) -> usize {
        self.min_rationale_length
    }

    /// Returns a minimum risk assessment length in characters.
    pub const fn min_risk_assessment_length(&self) -> usize {
        self.min_risk_assessment_length
    }
}
