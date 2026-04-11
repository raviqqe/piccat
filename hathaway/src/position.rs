//! A position.

mod value;

pub use self::value::PositionValue;
use crate::ContractId;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A position.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Position {
    contract_id: ContractId,
    quantity: Decimal,
    average_cost: Decimal,
}

impl Position {
    /// Creates a position.
    pub const fn new(contract_id: ContractId, quantity: Decimal, average_cost: Decimal) -> Self {
        Self {
            contract_id,
            quantity,
            average_cost,
        }
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.contract_id
    }

    /// Returns a quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns a average cost per share.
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

    /// Returns an unrealized profit or loss at a given price.
    pub fn unrealized_profit_and_loss(&self, price: Decimal) -> Decimal {
        self.market_value(price) - self.cost_basis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_position() -> Position {
        Position::new(
            ContractId::new(0),
            Decimal::new(100, 0),
            Decimal::new(15000, 2),
        )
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
