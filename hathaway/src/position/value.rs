//! A position.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A position.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct PositionValue {
    quantity: Decimal,
    average_cost: Decimal,
}

impl PositionValue {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_position() -> PositionValue {
        PositionValue::new(Decimal::new(100, 0), Decimal::new(15000, 2))
    }

    #[test]
    fn create() {
        let value = create_position();

        assert_eq!(value.quantity(), Decimal::new(100, 0));
        assert_eq!(value.average_cost(), Decimal::new(15000, 2));
    }

    #[test]
    fn round_trip_json() {
        let value = create_position();
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: PositionValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }
}
