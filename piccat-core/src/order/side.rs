//! An order side.

use core::fmt::{self, Display, Formatter};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A side of an order.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderSide {
    /// A buy order.
    Buy,
    /// A sell order.
    Sell,
}

impl Display for OrderSide {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Buy => write!(formatter, "buy"),
            Self::Sell => write!(formatter, "sell"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize() {
        assert_eq!(serde_json::to_string(&OrderSide::Buy).unwrap(), "\"buy\"");
    }

    #[test]
    fn deserialize() {
        assert_eq!(
            serde_json::from_str::<OrderSide>("\"sell\"").unwrap(),
            OrderSide::Sell,
        );
    }
}
