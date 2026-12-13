//! An order type.

use core::fmt::{self, Display, Formatter};
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A type of an order.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    /// Executes at the specified price or better.
    Limit {
        /// A limit price.
        price: Decimal,
    },
    /// Executes at the best available price.
    Market,
}

impl Display for OrderType {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Market => write!(formatter, "market"),
            Self::Limit { price } => write!(formatter, "limit@{price}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize_market() {
        assert_eq!(
            serde_json::to_string(&OrderType::Market).unwrap(),
            "\"market\""
        );
    }

    #[test]
    fn serialize_limit() {
        let r#type = OrderType::Limit {
            price: Decimal::new(15050, 2),
        };

        let json = serde_json::to_string(&r#type).unwrap();

        assert!(json.contains("150.50"));
    }

    #[test]
    fn round_trip_limit() {
        let r#type = OrderType::Limit {
            price: Decimal::new(15050, 2),
        };

        let json = serde_json::to_string(&r#type).unwrap();
        let deserialized: OrderType = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, r#type);
    }
}
