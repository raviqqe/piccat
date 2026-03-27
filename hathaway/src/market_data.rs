//! Market data for a single asset.

use crate::Fundamentals;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Market data.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct MarketData {
    symbol: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    high: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    low: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    close: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    volume: Option<u64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thirteen_week_high: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thirteen_week_low: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    twenty_six_week_high: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    twenty_six_week_low: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fifty_two_week_high: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fifty_two_week_low: Option<Decimal>,
    fundamentals: Option<Fundamentals>,
}

impl MarketData {
    /// Creates market data.
    pub const fn new(symbol: String, timestamp: DateTime<Utc>) -> Self {
        Self {
            symbol,
            open: None,
            high: None,
            low: None,
            close: None,
            last: None,
            last_size: None,
            volume: None,
            timestamp,
            bid: None,
            ask: None,
            bid_size: None,
            ask_size: None,
            average_volume: None,
            thirteen_week_high: None,
            thirteen_week_low: None,
            twenty_six_week_high: None,
            twenty_six_week_low: None,
            fifty_two_week_high: None,
            fifty_two_week_low: None,
            fundamentals: None,
        }
    }

    /// Returns the ticker symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Returns the open price.
    pub const fn open(&self) -> Option<Decimal> {
        self.open
    }

    /// Sets the open price.
    pub const fn with_open(mut self, value: Option<Decimal>) -> Self {
        self.open = value;
        self
    }

    /// Returns the high price.
    pub const fn high(&self) -> Option<Decimal> {
        self.high
    }

    /// Sets the high price.
    pub const fn with_high(mut self, value: Option<Decimal>) -> Self {
        self.high = value;
        self
    }

    /// Returns the low price.
    pub const fn low(&self) -> Option<Decimal> {
        self.low
    }

    /// Sets the low price.
    pub const fn with_low(mut self, value: Option<Decimal>) -> Self {
        self.low = value;
        self
    }

    /// Returns the close price.
    pub const fn close(&self) -> Option<Decimal> {
        self.close
    }

    /// Sets the close price.
    pub const fn with_close(mut self, value: Option<Decimal>) -> Self {
        self.close = value;
        self
    }

    /// Returns the last traded price.
    pub const fn last(&self) -> Option<Decimal> {
        self.last
    }

    /// Sets the last traded price.
    pub const fn with_last(mut self, value: Option<Decimal>) -> Self {
        self.last = value;
        self
    }

    /// Returns the last traded size.
    pub const fn last_size(&self) -> Option<u64> {
        self.last_size
    }

    /// Sets the last traded size.
    pub const fn with_last_size(mut self, value: Option<u64>) -> Self {
        self.last_size = value;
        self
    }

    /// Returns the trading volume.
    pub const fn volume(&self) -> Option<u64> {
        self.volume
    }

    /// Sets the trading volume.
    pub const fn with_volume(mut self, value: Option<u64>) -> Self {
        self.volume = value;
        self
    }

    /// Returns the data timestamp.
    pub const fn timestamp(&self) -> DateTime<Utc> {
        self.timestamp
    }

    /// Returns fundamental data if available.
    pub const fn fundamentals(&self) -> Option<&Fundamentals> {
        self.fundamentals.as_ref()
    }

    /// Sets fundamental data.
    pub const fn with_fundamentals(mut self, value: Option<Fundamentals>) -> Self {
        self.fundamentals = value;
        self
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

    /// Returns the 13-week high.
    pub const fn thirteen_week_high(&self) -> Option<Decimal> {
        self.thirteen_week_high
    }

    /// Sets the 13-week high.
    pub const fn with_thirteen_week_high(mut self, value: Option<Decimal>) -> Self {
        self.thirteen_week_high = value;
        self
    }

    /// Returns the 13-week low.
    pub const fn thirteen_week_low(&self) -> Option<Decimal> {
        self.thirteen_week_low
    }

    /// Sets the 13-week low.
    pub const fn with_thirteen_week_low(mut self, value: Option<Decimal>) -> Self {
        self.thirteen_week_low = value;
        self
    }

    /// Returns the 26-week high.
    pub const fn twenty_six_week_high(&self) -> Option<Decimal> {
        self.twenty_six_week_high
    }

    /// Sets the 26-week high.
    pub const fn with_twenty_six_week_high(mut self, value: Option<Decimal>) -> Self {
        self.twenty_six_week_high = value;
        self
    }

    /// Returns the 26-week low.
    pub const fn twenty_six_week_low(&self) -> Option<Decimal> {
        self.twenty_six_week_low
    }

    /// Sets the 26-week low.
    pub const fn with_twenty_six_week_low(mut self, value: Option<Decimal>) -> Self {
        self.twenty_six_week_low = value;
        self
    }

    /// Returns the 52-week high.
    pub const fn fifty_two_week_high(&self) -> Option<Decimal> {
        self.fifty_two_week_high
    }

    /// Sets the 52-week high.
    pub const fn with_fifty_two_week_high(mut self, value: Option<Decimal>) -> Self {
        self.fifty_two_week_high = value;
        self
    }

    /// Returns the 52-week low.
    pub const fn fifty_two_week_low(&self) -> Option<Decimal> {
        self.fifty_two_week_low
    }

    /// Sets the 52-week low.
    pub const fn with_fifty_two_week_low(mut self, value: Option<Decimal>) -> Self {
        self.fifty_two_week_low = value;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_market_data() -> MarketData {
        MarketData::new(
            "AAPL".into(),
            DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                .unwrap()
                .into(),
        )
        .with_open(Some(Decimal::new(14900, 2)))
        .with_high(Some(Decimal::new(15200, 2)))
        .with_low(Some(Decimal::new(14850, 2)))
        .with_close(Some(Decimal::new(15100, 2)))
        .with_volume(Some(1_000_000))
        .with_fundamentals(Some(
            Fundamentals::new()
                .with_pe_ratio(Some(Decimal::new(2850, 2)))
                .with_eps(Some(Decimal::new(630, 2))),
        ))
    }

    #[test]
    fn create() {
        let data = create_market_data();

        assert_eq!(data.symbol(), "AAPL");
        assert_eq!(data.close(), Some(Decimal::new(15100, 2)));
        assert_eq!(data.volume(), Some(1_000_000));
        assert!(data.last_size().is_none());
        assert!(data.bid().is_none());
        assert!(data.ask().is_none());
        assert!(data.bid_size().is_none());
        assert!(data.ask_size().is_none());
        assert!(data.average_volume().is_none());
        assert!(data.thirteen_week_high().is_none());
        assert!(data.thirteen_week_low().is_none());
        assert!(data.twenty_six_week_high().is_none());
        assert!(data.twenty_six_week_low().is_none());
        assert!(data.fifty_two_week_high().is_none());
        assert!(data.fifty_two_week_low().is_none());
    }

    #[test]
    fn set_quote_fields() {
        let data = create_market_data()
            .with_last_size(Some(100))
            .with_bid(Some(Decimal::new(15090, 2)))
            .with_ask(Some(Decimal::new(15110, 2)))
            .with_bid_size(Some(500))
            .with_ask_size(Some(300))
            .with_average_volume(Some(2_500_000))
            .with_thirteen_week_high(Some(Decimal::new(16000, 2)))
            .with_thirteen_week_low(Some(Decimal::new(13000, 2)))
            .with_twenty_six_week_high(Some(Decimal::new(17000, 2)))
            .with_twenty_six_week_low(Some(Decimal::new(12000, 2)))
            .with_fifty_two_week_high(Some(Decimal::new(18000, 2)))
            .with_fifty_two_week_low(Some(Decimal::new(11000, 2)));

        assert_eq!(data.last_size(), Some(100));
        assert_eq!(data.bid(), Some(Decimal::new(15090, 2)));
        assert_eq!(data.ask(), Some(Decimal::new(15110, 2)));
        assert_eq!(data.bid_size(), Some(500));
        assert_eq!(data.ask_size(), Some(300));
        assert_eq!(data.average_volume(), Some(2_500_000));
        assert_eq!(data.thirteen_week_high(), Some(Decimal::new(16000, 2)));
        assert_eq!(data.thirteen_week_low(), Some(Decimal::new(13000, 2)));
        assert_eq!(data.twenty_six_week_high(), Some(Decimal::new(17000, 2)));
        assert_eq!(data.twenty_six_week_low(), Some(Decimal::new(12000, 2)));
        assert_eq!(data.fifty_two_week_high(), Some(Decimal::new(18000, 2)));
        assert_eq!(data.fifty_two_week_low(), Some(Decimal::new(11000, 2)));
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
            .with_last_size(Some(100))
            .with_bid(Some(Decimal::new(15090, 2)))
            .with_ask(Some(Decimal::new(15110, 2)))
            .with_bid_size(Some(500))
            .with_ask_size(Some(300))
            .with_average_volume(Some(2_500_000))
            .with_thirteen_week_high(Some(Decimal::new(16000, 2)))
            .with_thirteen_week_low(Some(Decimal::new(13000, 2)))
            .with_twenty_six_week_high(Some(Decimal::new(17000, 2)))
            .with_twenty_six_week_low(Some(Decimal::new(12000, 2)))
            .with_fifty_two_week_high(Some(Decimal::new(18000, 2)))
            .with_fifty_two_week_low(Some(Decimal::new(11000, 2)));
        let json = serde_json::to_string(&data).unwrap();
        let deserialized: MarketData = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, data);
    }

    #[test]
    fn skip_none_quote_fields_in_json() {
        let data = create_market_data();
        let json = serde_json::to_string(&data).unwrap();

        assert!(!json.contains("last_size"));
        assert!(!json.contains("bid"));
        assert!(!json.contains("ask"));
        assert!(!json.contains("average_volume"));
        assert!(!json.contains("thirteen_week"));
        assert!(!json.contains("twenty_six_week"));
        assert!(!json.contains("fifty_two_week"));
    }
}
