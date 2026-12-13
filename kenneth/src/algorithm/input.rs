//! An algorithm input.

use core::time::Duration;
use pickat_core::{Bar, Position};
use rust_decimal::Decimal;

/// An algorithm input.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub struct AlgorithmInput {
    bar_interval: Duration,
    bars: Vec<Bar>,
    position: Position,
    cash: Decimal,
}

impl AlgorithmInput {
    /// Creates an algorithm input.
    pub const fn new(
        bar_interval: Duration,
        bars: Vec<Bar>,
        position: Position,
        cash: Decimal,
    ) -> Self {
        Self {
            bar_interval,
            bars,
            position,
            cash,
        }
    }

    /// Returns a bar interval.
    pub const fn bar_interval(&self) -> Duration {
        self.bar_interval
    }

    /// Returns completed bars from the oldest to the latest.
    pub const fn bars(&self) -> &[Bar] {
        self.bars.as_slice()
    }

    /// Returns a position of a security.
    pub const fn position(&self) -> &Position {
        &self.position
    }

    /// Returns a cash balance in the currency of a security.
    pub const fn cash(&self) -> Decimal {
        self.cash
    }
}
