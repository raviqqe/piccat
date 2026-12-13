//! An algorithm output.

use rust_decimal::Decimal;

/// An algorithm output.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Default, Eq, PartialEq)]
pub struct AlgorithmOutput {
    target_position: Option<TargetPosition>,
    logs: Vec<String>,
}

impl AlgorithmOutput {
    /// Creates an algorithm output.
    pub const fn new(target_position: Option<TargetPosition>, logs: Vec<String>) -> Self {
        Self {
            target_position,
            logs,
        }
    }

    /// Returns a target position.
    ///
    /// `None` means that an algorithm keeps the current position.
    pub const fn target_position(&self) -> Option<&TargetPosition> {
        self.target_position.as_ref()
    }

    /// Returns log messages.
    pub const fn logs(&self) -> &[String] {
        self.logs.as_slice()
    }
}

/// A target position.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub struct TargetPosition {
    quantity: Decimal,
    rationale: String,
}

impl TargetPosition {
    /// Creates a target position.
    pub const fn new(quantity: Decimal, rationale: String) -> Self {
        Self {
            quantity,
            rationale,
        }
    }

    /// Returns a quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns a rationale.
    pub const fn rationale(&self) -> &str {
        self.rationale.as_str()
    }
}
