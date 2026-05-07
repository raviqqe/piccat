//! A market depth level.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A market depth level.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MarketDepthLevel {
    price: Decimal,
    size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    market_maker: Option<String>,
}

impl MarketDepthLevel {
    /// Creates a market depth level.
    pub const fn new(price: Decimal, size: u64, market_maker: Option<String>) -> Self {
        Self {
            price,
            size,
            market_maker,
        }
    }

    /// Returns a price.
    pub const fn price(&self) -> Decimal {
        self.price
    }

    /// Returns a size.
    pub const fn size(&self) -> u64 {
        self.size
    }

    /// Returns a market maker identifier.
    pub fn market_maker(&self) -> Option<&str> {
        self.market_maker.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let level = MarketDepthLevel::new(Decimal::new(15010, 2), 200, Some("ARCA".into()));

        assert_eq!(level.price(), Decimal::new(15010, 2));
        assert_eq!(level.size(), 200);
        assert_eq!(level.market_maker(), Some("ARCA"));
    }

    #[test]
    fn omit_market_maker() {
        let level = MarketDepthLevel::new(Decimal::new(15005, 2), 350, None);

        assert_eq!(level.market_maker(), None);
    }

    #[test]
    fn round_trip_json() {
        let level = MarketDepthLevel::new(Decimal::new(15010, 2), 200, Some("ARCA".into()));
        let json = serde_json::to_string(&level).unwrap();

        assert_eq!(
            serde_json::from_str::<MarketDepthLevel>(&json).unwrap(),
            level,
        );
    }

    #[test]
    fn skip_missing_market_maker_in_json() {
        let level = MarketDepthLevel::new(Decimal::new(15005, 2), 350, None);
        let json = serde_json::to_string(&level).unwrap();

        assert!(!json.contains("market_maker"));
    }
}
