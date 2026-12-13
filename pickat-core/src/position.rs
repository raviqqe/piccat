//! A position.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A position.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Position {
    quantity: Decimal,
    average_cost: Decimal,
}

impl Position {
    /// Creates a position.
    pub const fn new(quantity: Decimal, average_cost: Decimal) -> Self {
        Self {
            quantity,
            average_cost,
        }
    }

    /// Returns a quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns an average cost per share.
    pub const fn average_cost(&self) -> Decimal {
        self.average_cost
    }

    /// Returns a total market value at a given price.
    pub fn market_value(&self, current_price: Decimal) -> Decimal {
        self.quantity * current_price
    }

    /// Returns a total cost basis.
    pub fn cost_basis(&self) -> Decimal {
        self.quantity * self.average_cost
    }

    /// Returns a current value.
    pub fn current_value(&self, current_price: Option<Decimal>) -> Decimal {
        current_price
            .map(|price| self.market_value(price))
            .unwrap_or_else(|| self.cost_basis())
    }

    /// Returns an unrealized profit or loss at a given price.
    pub fn unrealized_profit_and_loss(&self, price: Decimal) -> Decimal {
        self.market_value(price) - self.cost_basis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_position() -> Position {
        Position::new(Decimal::new(100, 0), Decimal::new(15000, 2))
    }

    #[test]
    fn create() {
        let position = create_position();

        assert_eq!(position.quantity(), Decimal::new(100, 0));
        assert_eq!(position.average_cost(), Decimal::new(15000, 2));
    }

    #[test]
    fn compute_cost_basis() {
        assert_eq!(create_position().cost_basis(), Decimal::new(1_500_000, 2),);
    }

    #[test]
    fn compute_market_value() {
        assert_eq!(
            create_position().market_value(Decimal::new(16000, 2)),
            Decimal::new(1_600_000, 2),
        );
    }

    #[test]
    fn compute_current_value_with_price() {
        assert_eq!(
            create_position().current_value(Some(Decimal::new(16000, 2))),
            Decimal::new(1_600_000, 2),
        );
    }

    #[test]
    fn fall_back_to_cost_basis_without_price() {
        assert_eq!(
            create_position().current_value(None),
            Decimal::new(1_500_000, 2),
        );
    }

    #[test]
    fn compute_unrealized_profit() {
        assert_eq!(
            create_position().unrealized_profit_and_loss(Decimal::new(16000, 2)),
            Decimal::new(100_000, 2),
        );
    }

    #[test]
    fn compute_unrealized_loss() {
        assert_eq!(
            create_position().unrealized_profit_and_loss(Decimal::new(14000, 2)),
            Decimal::new(-100_000, 2),
        );
    }

    #[test]
    fn round_trip_json() {
        let position = create_position();
        let json = serde_json::to_string(&position).unwrap();
        let deserialized: Position = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, position);
    }
}
