//! Contract details.

use piccat_core::PriceIncrement;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Contract details.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ContractDetails {
    price_increments: Vec<PriceIncrement>,
    lot_size: Option<Decimal>,
}

impl ContractDetails {
    /// Creates contract details.
    pub const fn new(price_increments: Vec<PriceIncrement>, lot_size: Option<Decimal>) -> Self {
        Self {
            price_increments,
            lot_size,
        }
    }

    /// Returns price increments.
    pub fn price_increments(&self) -> &[PriceIncrement] {
        &self.price_increments
    }

    /// Returns a lot size.
    pub const fn lot_size(&self) -> Option<Decimal> {
        self.lot_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_increments() -> Vec<PriceIncrement> {
        vec![
            PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 1)),
            PriceIncrement::new(Decimal::new(10_000, 0), Decimal::new(5, 1)),
        ]
    }

    #[test]
    fn create() {
        let details = ContractDetails::new(create_increments(), Some(Decimal::new(100, 0)));

        assert_eq!(details.price_increments(), create_increments());
        assert_eq!(details.lot_size(), Some(Decimal::new(100, 0)));
    }

    #[test]
    fn omit_lot_size() {
        let details = ContractDetails::new(create_increments(), None);

        assert_eq!(details.lot_size(), None);
    }

    #[test]
    fn round_trip_json() {
        let details = ContractDetails::new(create_increments(), Some(Decimal::new(100, 0)));
        let json = serde_json::to_string(&details).unwrap();
        let deserialized: ContractDetails = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, details);
    }

    #[test]
    fn round_trip_json_without_lot_size() {
        let details = ContractDetails::new(create_increments(), None);
        let json = serde_json::to_string(&details).unwrap();
        let deserialized: ContractDetails = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, details);
    }
}
