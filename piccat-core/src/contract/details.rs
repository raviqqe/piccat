//! Contract details.

use super::{PriceIncrement, SecurityType};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Contract details.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ContractDetails {
    security_type: SecurityType,
    price_increments: Vec<PriceIncrement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lot_size: Option<Decimal>,
}

impl ContractDetails {
    /// Creates contract details.
    pub const fn new(
        security_type: SecurityType,
        price_increments: Vec<PriceIncrement>,
        lot_size: Option<Decimal>,
    ) -> Self {
        Self {
            security_type,
            price_increments,
            lot_size,
        }
    }

    /// Returns a security type.
    pub const fn security_type(&self) -> SecurityType {
        self.security_type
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
        let details = ContractDetails::new(
            SecurityType::Stock,
            create_increments(),
            Some(Decimal::new(100, 0)),
        );

        assert_eq!(details.security_type(), SecurityType::Stock);
        assert_eq!(details.price_increments(), create_increments());
        assert_eq!(details.lot_size(), Some(Decimal::new(100, 0)));
    }

    #[test]
    fn omit_lot_size() {
        let details = ContractDetails::new(SecurityType::Etf, create_increments(), None);

        assert_eq!(details.lot_size(), None);
    }

    #[test]
    fn round_trip_json() {
        let details = ContractDetails::new(
            SecurityType::Stock,
            create_increments(),
            Some(Decimal::new(100, 0)),
        );
        let json = serde_json::to_string(&details).unwrap();
        let deserialized: ContractDetails = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, details);
    }

    #[test]
    fn round_trip_json_without_lot_size() {
        let details = ContractDetails::new(SecurityType::Etf, create_increments(), None);
        let json = serde_json::to_string(&details).unwrap();
        let deserialized: ContractDetails = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, details);
    }

    #[test]
    fn skip_missing_lot_size_in_json() {
        let json = serde_json::to_string(&ContractDetails::new(
            SecurityType::Etf,
            create_increments(),
            None,
        ))
        .unwrap();

        assert!(!json.contains("lot_size"));
    }
}
