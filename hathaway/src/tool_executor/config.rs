//! A tool executor configuration.

use crate::Currency;
use alloc::collections::BTreeSet;
use rust_decimal::Decimal;

/// A tool executor configuration.
#[derive(Clone, Debug)]
pub struct ToolExecutorConfig {
    currencies: BTreeSet<Currency>,
    min_rationale_length: usize,
    max_position_ratio: Decimal,
    min_cash_reserve_ratio: Decimal,
}

impl ToolExecutorConfig {
    /// Creates a configuration.
    pub const fn new(
        currencies: BTreeSet<Currency>,
        min_rationale_length: usize,
        max_position_ratio: Decimal,
        min_cash_reserve_ratio: Decimal,
    ) -> Self {
        Self {
            currencies,
            min_rationale_length,
            max_position_ratio,
            min_cash_reserve_ratio,
        }
    }

    /// Returns currencies.
    pub const fn currencies(&self) -> &BTreeSet<Currency> {
        &self.currencies
    }

    /// Returns a minimum rationale length in characters.
    pub const fn min_rationale_length(&self) -> usize {
        self.min_rationale_length
    }

    /// Returns a maximum position ratio.
    pub const fn max_position_ratio(&self) -> Decimal {
        self.max_position_ratio
    }

    /// Returns a minimum cash reserve ratio.
    pub const fn min_cash_reserve_ratio(&self) -> Decimal {
        self.min_cash_reserve_ratio
    }
}
