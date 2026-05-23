//! A tool executor configuration.

use crate::Currency;
use alloc::collections::BTreeSet;
use rust_decimal::Decimal;
use uuid::Uuid;

/// A tool executor configuration.
#[derive(Debug)]
pub struct ToolExecutorConfig {
    currencies: BTreeSet<Currency>,
    min_rationale_length: usize,
    max_position_ratio: Decimal,
    min_cash_reserve_ratio: Decimal,
    sender: String,
    chat_groups: BTreeSet<Uuid>,
    allowed_tools: BTreeSet<String>,
}

impl ToolExecutorConfig {
    /// Creates a configuration.
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        currencies: BTreeSet<Currency>,
        min_rationale_length: usize,
        max_position_ratio: Decimal,
        min_cash_reserve_ratio: Decimal,
        sender: String,
        chat_groups: BTreeSet<Uuid>,
        allowed_tools: BTreeSet<String>,
    ) -> Self {
        Self {
            currencies,
            min_rationale_length,
            max_position_ratio,
            min_cash_reserve_ratio,
            sender,
            chat_groups,
            allowed_tools,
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

    /// Returns a sender identifier attached to outgoing chat messages.
    pub fn sender(&self) -> &str {
        &self.sender
    }

    /// Returns chat group UUIDs the executor is permitted to interact with.
    pub const fn chat_groups(&self) -> &BTreeSet<Uuid> {
        &self.chat_groups
    }

    /// Returns names of tools the executor is permitted to invoke.
    pub const fn allowed_tools(&self) -> &BTreeSet<String> {
        &self.allowed_tools
    }
}
