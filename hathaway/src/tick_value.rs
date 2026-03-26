//! A tick value.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A tick value.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TickValue {
    /// A price value.
    Price(Decimal),
    /// A size value.
    Size(Decimal),
}

impl TickValue {
    /// Returns an inner decimal value.
    pub const fn decimal(&self) -> Decimal {
        match self {
            Self::Price(value) | Self::Size(value) => *value,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_price_decimal() {
        assert_eq!(
            TickValue::Price(Decimal::new(15100, 2)).decimal(),
            Decimal::new(15100, 2),
        );
    }

    #[test]
    fn extract_size_decimal() {
        assert_eq!(
            TickValue::Size(Decimal::new(1_000_000, 0)).decimal(),
            Decimal::new(1_000_000, 0),
        );
    }

    #[test]
    fn round_trip_json() {
        let value = TickValue::Price(Decimal::new(15100, 2));
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: TickValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }
}
