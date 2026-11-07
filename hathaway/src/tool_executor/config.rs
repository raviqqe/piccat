//! A tool executor configuration.

use alloc::collections::BTreeSet;
use mafty::{Currency, RiskLimit};
use rust_decimal::Decimal;
use uuid::Uuid;

/// A tool executor configuration.
#[derive(Debug)]
pub struct ToolExecutorConfig {
    currencies: BTreeSet<Currency>,
    min_rationale_length: usize,
    risk_limit: RiskLimit,
    agent: String,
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
        agent: String,
        chat_groups: BTreeSet<Uuid>,
        allowed_tools: BTreeSet<String>,
    ) -> Self {
        Self {
            currencies,
            min_rationale_length,
            risk_limit: RiskLimit::new(max_position_ratio, min_cash_reserve_ratio),
            agent,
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

    /// Returns a risk limit.
    pub const fn risk_limit(&self) -> &RiskLimit {
        &self.risk_limit
    }

    /// Returns an agent name.
    pub fn agent(&self) -> &str {
        &self.agent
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
