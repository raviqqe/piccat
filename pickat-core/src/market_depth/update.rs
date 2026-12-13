//! A market depth update.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// A market depth update.
// TODO Refactor this into an enum.
#[derive(Debug, Eq, PartialEq)]
pub struct MarketDepthUpdate {
    side: MarketDepthSide,
    operation: MarketDepthOperation,
    index: u32,
    price: Decimal,
    size: u64,
    market_maker: Option<String>,
    time: DateTime<Utc>,
}

impl MarketDepthUpdate {
    /// Creates a market depth update.
    pub const fn new(
        side: MarketDepthSide,
        operation: MarketDepthOperation,
        index: u32,
        price: Decimal,
        size: u64,
        market_maker: Option<String>,
        time: DateTime<Utc>,
    ) -> Self {
        Self {
            side,
            operation,
            index,
            price,
            size,
            market_maker,
            time,
        }
    }

    /// Returns a side.
    pub const fn side(&self) -> MarketDepthSide {
        self.side
    }

    /// Returns an operation.
    pub const fn operation(&self) -> MarketDepthOperation {
        self.operation
    }

    /// Returns an index.
    pub const fn index(&self) -> u32 {
        self.index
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

    /// Converts an update into a market maker.
    pub fn into_market_maker(self) -> Option<String> {
        self.market_maker
    }

    /// Returns a time.
    pub const fn time(&self) -> DateTime<Utc> {
        self.time
    }
}

/// A side of a market depth.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarketDepthSide {
    /// The bid side.
    Bid,
    /// The ask side.
    Ask,
}

/// A market depth operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarketDepthOperation {
    /// Inserts a new row.
    Insert,
    /// Replaces a row.
    Update,
    /// Removes a row.
    Delete,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    #[test]
    fn create() {
        let update = MarketDepthUpdate::new(
            MarketDepthSide::Bid,
            MarketDepthOperation::Insert,
            0,
            Decimal::new(15010, 2),
            200,
            Some("ARCA".into()),
            sample_time(),
        );

        assert_eq!(update.side(), MarketDepthSide::Bid);
        assert_eq!(update.operation(), MarketDepthOperation::Insert);
        assert_eq!(update.index(), 0);
        assert_eq!(update.price(), Decimal::new(15010, 2));
        assert_eq!(update.size(), 200);
        assert_eq!(update.market_maker(), Some("ARCA"));
        assert_eq!(update.time(), sample_time());
    }

    #[test]
    fn omit_market_maker() {
        let update = MarketDepthUpdate::new(
            MarketDepthSide::Ask,
            MarketDepthOperation::Update,
            1,
            Decimal::new(15020, 2),
            100,
            None,
            sample_time(),
        );

        assert_eq!(update.market_maker(), None);
        assert_eq!(update.into_market_maker(), None);
    }
}
