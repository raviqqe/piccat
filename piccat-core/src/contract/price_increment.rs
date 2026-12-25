//! A price increment.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A price increment.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PriceIncrement {
    lower_bound: Decimal,
    increment: Decimal,
}

impl PriceIncrement {
    /// Creates a price increment.
    pub const fn new(lower_bound: Decimal, increment: Decimal) -> Self {
        Self {
            lower_bound,
            increment,
        }
    }

    /// Returns an inclusive lower bound of prices.
    pub const fn lower_bound(&self) -> Decimal {
        self.lower_bound
    }

    /// Returns an increment.
    pub const fn increment(&self) -> Decimal {
        self.increment
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_increment() -> PriceIncrement {
        PriceIncrement::new(Decimal::new(1_000, 0), Decimal::new(5, 1))
    }

    #[test]
    fn create() {
        let increment = create_increment();

        assert_eq!(increment.lower_bound(), Decimal::new(1_000, 0));
        assert_eq!(increment.increment(), Decimal::new(5, 1));
    }

    #[test]
    fn round_trip_json() {
        let increment = create_increment();
        let json = serde_json::to_string(&increment).unwrap();
        let deserialized: PriceIncrement = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, increment);
    }
}
