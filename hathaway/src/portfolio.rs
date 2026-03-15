//! A portfolio.

use crate::Position;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A portfolio consisting of cash and held positions.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Portfolio {
    cash: Decimal,
    positions: Vec<Position>,
}

impl Portfolio {
    /// Creates a portfolio.
    pub const fn new(cash: Decimal, positions: Vec<Position>) -> Self {
        Self { cash, positions }
    }

    /// Returns the available cash balance.
    pub const fn cash(&self) -> Decimal {
        self.cash
    }

    /// Returns all held positions.
    pub fn positions(&self) -> &[Position] {
        &self.positions
    }

    /// Finds a position by its ticker symbol.
    pub fn position(&self, symbol: &str) -> Option<&Position> {
        self.positions
            .iter()
            .find(|position| position.symbol() == symbol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_portfolio() -> Portfolio {
        Portfolio::new(
            Decimal::new(50_000_00, 2),
            vec![
                Position::new("AAPL".into(), Decimal::new(10, 0), Decimal::new(15000, 2)),
                Position::new("SPY".into(), Decimal::new(20, 0), Decimal::new(45000, 2)),
            ],
        )
    }

    #[test]
    fn create() {
        let portfolio = create_portfolio();

        assert_eq!(portfolio.cash(), Decimal::new(50_000_00, 2));
        assert_eq!(portfolio.positions().len(), 2);
    }

    #[test]
    fn find_position() {
        let portfolio = create_portfolio();

        assert_eq!(portfolio.position("AAPL").unwrap().symbol(), "AAPL",);
    }

    #[test]
    fn find_missing_position() {
        assert!(create_portfolio().position("TSLA").is_none());
    }

    #[test]
    fn round_trip_json() {
        let portfolio = create_portfolio();
        let json = serde_json::to_string(&portfolio).unwrap();
        let deserialized: Portfolio = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, portfolio);
    }
}
