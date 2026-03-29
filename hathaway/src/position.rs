//! A portfolio position.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A held position in a single asset.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Position {
    // TODO Use a contract ID.
    symbol: String,
    quantity: Decimal,
    average_cost: Decimal,
}

impl Position {
    /// Creates a position.
    pub const fn new(symbol: String, quantity: Decimal, average_cost: Decimal) -> Self {
        Self {
            symbol,
            quantity,
            average_cost,
        }
    }

    /// Returns the ticker symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Returns the held quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns the average cost per share.
    pub const fn average_cost(&self) -> Decimal {
        self.average_cost
    }

    /// Returns the total market value at a given price.
    pub fn market_value(&self, current_price: Decimal) -> Decimal {
        self.quantity * current_price
    }

    /// Returns the total cost basis.
    pub fn cost_basis(&self) -> Decimal {
        self.quantity * self.average_cost
    }

    /// Returns the unrealized profit or loss at a given price.
    pub fn unrealized_profit_and_loss(&self, current_price: Decimal) -> Decimal {
        self.market_value(current_price) - self.cost_basis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_position() -> Position {
        Position::new("AAPL".into(), Decimal::new(100, 0), Decimal::new(15000, 2))
    }

    #[test]
    fn create() {
        let position = create_position();

        assert_eq!(position.symbol(), "AAPL");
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
