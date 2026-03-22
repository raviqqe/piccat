//! Market data for a single asset.

use crate::Fundamentals;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Market data.
// TODO Make all fields optional.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct MarketData {
    symbol: String,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: u64,
    timestamp: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bid: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ask: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bid_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ask_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    average_volume: Option<u64>,
    fundamentals: Option<Fundamentals>,
}

impl MarketData {
    /// Creates market data.
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        symbol: String,
        open: Decimal,
        high: Decimal,
        low: Decimal,
        close: Decimal,
        volume: u64,
        timestamp: DateTime<Utc>,
        fundamentals: Option<Fundamentals>,
    ) -> Self {
        Self {
            symbol,
            open,
            high,
            low,
            close,
            volume,
            timestamp,
            bid: None,
            ask: None,
            bid_size: None,
            ask_size: None,
            average_volume: None,
            fundamentals,
        }
    }

    /// Returns the ticker symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Returns the open price.
    pub const fn open(&self) -> Decimal {
        self.open
    }

    /// Returns the high price.
    pub const fn high(&self) -> Decimal {
        self.high
    }

    /// Returns the low price.
    pub const fn low(&self) -> Decimal {
        self.low
    }

    /// Returns the close price.
    pub const fn close(&self) -> Decimal {
        self.close
    }

    /// Returns the trading volume.
    pub const fn volume(&self) -> u64 {
        self.volume
    }

    /// Returns the data timestamp.
    pub const fn timestamp(&self) -> DateTime<Utc> {
        self.timestamp
    }

    /// Returns fundamental data if available.
    pub const fn fundamentals(&self) -> Option<&Fundamentals> {
        self.fundamentals.as_ref()
    }

    /// Returns the bid price.
    pub const fn bid(&self) -> Option<Decimal> {
        self.bid
    }

    /// Sets the bid price.
    pub const fn with_bid(mut self, value: Option<Decimal>) -> Self {
        self.bid = value;
        self
    }

    /// Returns the ask price.
    pub const fn ask(&self) -> Option<Decimal> {
        self.ask
    }

    /// Sets the ask price.
    pub const fn with_ask(mut self, value: Option<Decimal>) -> Self {
        self.ask = value;
        self
    }

    /// Returns the bid size.
    pub const fn bid_size(&self) -> Option<u64> {
        self.bid_size
    }

    /// Sets the bid size.
    pub const fn with_bid_size(mut self, value: Option<u64>) -> Self {
        self.bid_size = value;
        self
    }

    /// Returns the ask size.
    pub const fn ask_size(&self) -> Option<u64> {
        self.ask_size
    }

    /// Sets the ask size.
    pub const fn with_ask_size(mut self, value: Option<u64>) -> Self {
        self.ask_size = value;
        self
    }

    /// Returns the average daily volume.
    pub const fn average_volume(&self) -> Option<u64> {
        self.average_volume
    }

    /// Sets the average daily volume.
    pub const fn with_average_volume(mut self, value: Option<u64>) -> Self {
        self.average_volume = value;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_market_data() -> MarketData {
        MarketData::new(
            "AAPL".into(),
            Decimal::new(14900, 2),
            Decimal::new(15200, 2),
            Decimal::new(14850, 2),
            Decimal::new(15100, 2),
            1_000_000,
            DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                .unwrap()
                .into(),
            Some(
                Fundamentals::new()
                    .with_pe_ratio(Some(Decimal::new(2850, 2)))
                    .with_eps(Some(Decimal::new(630, 2))),
            ),
        )
    }

    #[test]
    fn create() {
        let data = create_market_data();

        assert_eq!(data.symbol(), "AAPL");
        assert_eq!(data.close(), Decimal::new(15100, 2));
        assert_eq!(data.volume(), 1_000_000);
        assert!(data.bid().is_none());
        assert!(data.ask().is_none());
        assert!(data.bid_size().is_none());
        assert!(data.ask_size().is_none());
        assert!(data.average_volume().is_none());
    }

    #[test]
    fn set_quote_fields() {
        let data = create_market_data()
            .with_bid(Some(Decimal::new(15090, 2)))
            .with_ask(Some(Decimal::new(15110, 2)))
            .with_bid_size(Some(500))
            .with_ask_size(Some(300))
            .with_average_volume(Some(2_500_000));

        assert_eq!(data.bid(), Some(Decimal::new(15090, 2)));
        assert_eq!(data.ask(), Some(Decimal::new(15110, 2)));
        assert_eq!(data.bid_size(), Some(500));
        assert_eq!(data.ask_size(), Some(300));
        assert_eq!(data.average_volume(), Some(2_500_000));
    }

    #[test]
    fn access_fundamentals() {
        let data = create_market_data();
        let fundamentals = data.fundamentals().unwrap();

        assert_eq!(fundamentals.pe_ratio(), Some(Decimal::new(2850, 2)));
        assert_eq!(fundamentals.eps(), Some(Decimal::new(630, 2)));
        assert!(fundamentals.market_cap().is_none());
    }

    #[test]
    fn round_trip_json() {
        let data = create_market_data();
        let json = serde_json::to_string(&data).unwrap();
        let deserialized: MarketData = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, data);
    }

    #[test]
    fn round_trip_json_with_quote_fields() {
        let data = create_market_data()
            .with_bid(Some(Decimal::new(15090, 2)))
            .with_ask(Some(Decimal::new(15110, 2)))
            .with_bid_size(Some(500))
            .with_ask_size(Some(300))
            .with_average_volume(Some(2_500_000));
        let json = serde_json::to_string(&data).unwrap();
        let deserialized: MarketData = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, data);
    }

    #[test]
    fn skip_none_quote_fields_in_json() {
        let data = create_market_data();
        let json = serde_json::to_string(&data).unwrap();

        assert!(!json.contains("bid"));
        assert!(!json.contains("ask"));
        assert!(!json.contains("average_volume"));
    }
}
