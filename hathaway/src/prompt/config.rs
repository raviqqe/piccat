//! A system prompt configuration.

use crate::Currency;
use alloc::collections::BTreeSet;
use rust_decimal::Decimal;

/// A system prompt configuration.
#[derive(Clone, Debug)]
pub struct PromptConfig {
    currencies: BTreeSet<Currency>,
    min_rationale_length: usize,
    max_position_size: Decimal,
    min_cash_reserve: Decimal,
    max_sector_concentration: Decimal,
    min_core_positions: usize,
    loss_reduction_threshold: Decimal,
    loss_exit_threshold: Decimal,
    profit_taking_threshold: Decimal,
    min_daily_volume: u64,
}

impl PromptConfig {
    /// Creates a configuration.
    #[expect(clippy::too_many_arguments)]
    pub const fn new(
        currencies: BTreeSet<Currency>,
        min_rationale_length: usize,
        max_position_size: Decimal,
        min_cash_reserve: Decimal,
        max_sector_concentration: Decimal,
        min_core_positions: usize,
        loss_reduction_threshold: Decimal,
        loss_exit_threshold: Decimal,
        profit_taking_threshold: Decimal,
        min_daily_volume: u64,
    ) -> Self {
        Self {
            currencies,
            min_rationale_length,
            max_position_size,
            min_cash_reserve,
            max_sector_concentration,
            min_core_positions,
            loss_reduction_threshold,
            loss_exit_threshold,
            profit_taking_threshold,
            min_daily_volume,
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

    /// Returns a maximum position size as a ratio of total portfolio value.
    pub const fn max_position_size(&self) -> Decimal {
        self.max_position_size
    }

    /// Returns a minimum cash reserve as a ratio of total portfolio value.
    pub const fn min_cash_reserve(&self) -> Decimal {
        self.min_cash_reserve
    }

    /// Returns a maximum sector concentration as a ratio of total portfolio
    /// value.
    pub const fn max_sector_concentration(&self) -> Decimal {
        self.max_sector_concentration
    }

    /// Returns a minimum number of core positions.
    pub const fn min_core_positions(&self) -> usize {
        self.min_core_positions
    }

    /// Returns a loss ratio at which to reduce a core position by half.
    pub const fn loss_reduction_threshold(&self) -> Decimal {
        self.loss_reduction_threshold
    }

    /// Returns a loss ratio at which to exit a core position entirely.
    pub const fn loss_exit_threshold(&self) -> Decimal {
        self.loss_exit_threshold
    }

    /// Returns a gain ratio at which to trim a core position back to its
    /// original size.
    pub const fn profit_taking_threshold(&self) -> Decimal {
        self.profit_taking_threshold
    }

    /// Returns a minimum average daily trading volume in shares.
    pub const fn min_daily_volume(&self) -> u64 {
        self.min_daily_volume
    }
}
