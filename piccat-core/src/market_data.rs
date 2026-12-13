//! Market data.

use crate::ContractId;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Market data.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct MarketData {
    contract_id: ContractId,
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
    historical_volatility: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    implied_volatility: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    three_minute_volume: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    five_minute_volume: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ten_minute_volume: Option<u64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vwap: Option<Decimal>,
}

impl MarketData {
    /// Creates market data.
    pub const fn new(contract_id: ContractId, timestamp: DateTime<Utc>) -> Self {
        Self {
            contract_id,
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
            historical_volatility: None,
            implied_volatility: None,
            three_minute_volume: None,
            five_minute_volume: None,
            ten_minute_volume: None,
            thirteen_week_high: None,
            thirteen_week_low: None,
            twenty_six_week_high: None,
            twenty_six_week_low: None,
            fifty_two_week_high: None,
            fifty_two_week_low: None,
            vwap: None,
        }
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.contract_id
    }

    /// Returns an open price.
    pub const fn open(&self) -> Option<Decimal> {
        self.open
    }

    /// Sets an open price.
    pub const fn with_open(mut self, value: Option<Decimal>) -> Self {
        self.open = value;
        self
    }

    /// Returns a high price.
    pub const fn high(&self) -> Option<Decimal> {
        self.high
    }

    /// Sets a high price.
    pub const fn with_high(mut self, value: Option<Decimal>) -> Self {
        self.high = value;
        self
    }

    /// Returns a low price.
    pub const fn low(&self) -> Option<Decimal> {
        self.low
    }

    /// Sets a low price.
    pub const fn with_low(mut self, value: Option<Decimal>) -> Self {
        self.low = value;
        self
    }

    /// Returns a close price.
    pub const fn close(&self) -> Option<Decimal> {
        self.close
    }

    /// Sets a close price.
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

    /// Returns a timestamp.
    pub const fn timestamp(&self) -> DateTime<Utc> {
        self.timestamp
    }

    /// Returns a bid price.
    pub const fn bid(&self) -> Option<Decimal> {
        self.bid
    }

    /// Sets a bid price.
    pub const fn with_bid(mut self, value: Option<Decimal>) -> Self {
        self.bid = value;
        self
    }

    /// Returns an ask price.
    pub const fn ask(&self) -> Option<Decimal> {
        self.ask
    }

    /// Sets an ask price.
    pub const fn with_ask(mut self, value: Option<Decimal>) -> Self {
        self.ask = value;
        self
    }

    /// Returns a bid size.
    pub const fn bid_size(&self) -> Option<u64> {
        self.bid_size
    }

    /// Sets a bid size.
    pub const fn with_bid_size(mut self, value: Option<u64>) -> Self {
        self.bid_size = value;
        self
    }

    /// Returns an ask size.
    pub const fn ask_size(&self) -> Option<u64> {
        self.ask_size
    }

    /// Sets an ask size.
    pub const fn with_ask_size(mut self, value: Option<u64>) -> Self {
        self.ask_size = value;
        self
    }

    /// Returns an average daily volume.
    pub const fn average_volume(&self) -> Option<u64> {
        self.average_volume
    }

    /// Sets an average daily volume.
    pub const fn with_average_volume(mut self, value: Option<u64>) -> Self {
        self.average_volume = value;
        self
    }

    /// Returns a 30-day historical volatility.
    pub const fn historical_volatility(&self) -> Option<Decimal> {
        self.historical_volatility
    }

    /// Sets a 30-day historical volatility.
    pub const fn with_historical_volatility(mut self, value: Option<Decimal>) -> Self {
        self.historical_volatility = value;
        self
    }

    /// Returns a 30-day implied volatility.
    pub const fn implied_volatility(&self) -> Option<Decimal> {
        self.implied_volatility
    }

    /// Sets a 30-day implied volatility.
    pub const fn with_implied_volatility(mut self, value: Option<Decimal>) -> Self {
        self.implied_volatility = value;
        self
    }

    /// Returns a 3-minute volume.
    pub const fn three_minute_volume(&self) -> Option<u64> {
        self.three_minute_volume
    }

    /// Sets a 3-minute volume.
    pub const fn with_three_minute_volume(mut self, value: Option<u64>) -> Self {
        self.three_minute_volume = value;
        self
    }

    /// Returns a 5-minute volume.
    pub const fn five_minute_volume(&self) -> Option<u64> {
        self.five_minute_volume
    }

    /// Sets a 5-minute volume.
    pub const fn with_five_minute_volume(mut self, value: Option<u64>) -> Self {
        self.five_minute_volume = value;
        self
    }

    /// Returns a 10-minute volume.
    pub const fn ten_minute_volume(&self) -> Option<u64> {
        self.ten_minute_volume
    }

    /// Sets a 10-minute volume.
    pub const fn with_ten_minute_volume(mut self, value: Option<u64>) -> Self {
        self.ten_minute_volume = value;
        self
    }

    /// Returns a 13-week high.
    pub const fn thirteen_week_high(&self) -> Option<Decimal> {
        self.thirteen_week_high
    }

    /// Sets a 13-week high.
    pub const fn with_thirteen_week_high(mut self, value: Option<Decimal>) -> Self {
        self.thirteen_week_high = value;
        self
    }

    /// Returns a 13-week low.
    pub const fn thirteen_week_low(&self) -> Option<Decimal> {
        self.thirteen_week_low
    }

    /// Sets a 13-week low.
    pub const fn with_thirteen_week_low(mut self, value: Option<Decimal>) -> Self {
        self.thirteen_week_low = value;
        self
    }

    /// Returns a 26-week high.
    pub const fn twenty_six_week_high(&self) -> Option<Decimal> {
        self.twenty_six_week_high
    }

    /// Sets a 26-week high.
    pub const fn with_twenty_six_week_high(mut self, value: Option<Decimal>) -> Self {
        self.twenty_six_week_high = value;
        self
    }

    /// Returns a 26-week low.
    pub const fn twenty_six_week_low(&self) -> Option<Decimal> {
        self.twenty_six_week_low
    }

    /// Sets a 26-week low.
    pub const fn with_twenty_six_week_low(mut self, value: Option<Decimal>) -> Self {
        self.twenty_six_week_low = value;
        self
    }

    /// Returns a 52-week high.
    pub const fn fifty_two_week_high(&self) -> Option<Decimal> {
        self.fifty_two_week_high
    }

    /// Sets a 52-week high.
    pub const fn with_fifty_two_week_high(mut self, value: Option<Decimal>) -> Self {
        self.fifty_two_week_high = value;
        self
    }

    /// Returns a 52-week low.
    pub const fn fifty_two_week_low(&self) -> Option<Decimal> {
        self.fifty_two_week_low
    }

    /// Sets a 52-week low.
    pub const fn with_fifty_two_week_low(mut self, value: Option<Decimal>) -> Self {
        self.fifty_two_week_low = value;
        self
    }

    /// Returns a volume-weighted average price.
    pub const fn vwap(&self) -> Option<Decimal> {
        self.vwap
    }

    /// Sets a volume-weighted average price.
    pub const fn with_vwap(mut self, value: Option<Decimal>) -> Self {
        self.vwap = value;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_market_data() -> MarketData {
        MarketData::new(
            ContractId::new(0),
            DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                .unwrap()
                .into(),
        )
        .with_open(Some(Decimal::new(14900, 2)))
        .with_high(Some(Decimal::new(15200, 2)))
        .with_low(Some(Decimal::new(14850, 2)))
        .with_close(Some(Decimal::new(15100, 2)))
        .with_volume(Some(1_000_000))
    }

    #[test]
    fn create() {
        let data = create_market_data();

        assert_eq!(data.close(), Some(Decimal::new(15100, 2)));
        assert_eq!(data.volume(), Some(1_000_000));
        assert!(data.last_size().is_none());
        assert!(data.bid().is_none());
        assert!(data.ask().is_none());
        assert!(data.bid_size().is_none());
        assert!(data.ask_size().is_none());
        assert!(data.average_volume().is_none());
        assert!(data.historical_volatility().is_none());
        assert!(data.implied_volatility().is_none());
        assert!(data.three_minute_volume().is_none());
        assert!(data.five_minute_volume().is_none());
        assert!(data.ten_minute_volume().is_none());
        assert!(data.thirteen_week_high().is_none());
        assert!(data.thirteen_week_low().is_none());
        assert!(data.twenty_six_week_high().is_none());
        assert!(data.twenty_six_week_low().is_none());
        assert!(data.fifty_two_week_high().is_none());
        assert!(data.fifty_two_week_low().is_none());
        assert!(data.vwap().is_none());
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
            .with_historical_volatility(Some(Decimal::new(2500, 4)))
            .with_implied_volatility(Some(Decimal::new(3000, 4)))
            .with_three_minute_volume(Some(50_000))
            .with_five_minute_volume(Some(80_000))
            .with_ten_minute_volume(Some(150_000))
            .with_thirteen_week_high(Some(Decimal::new(16000, 2)))
            .with_thirteen_week_low(Some(Decimal::new(13000, 2)))
            .with_twenty_six_week_high(Some(Decimal::new(17000, 2)))
            .with_twenty_six_week_low(Some(Decimal::new(12000, 2)))
            .with_fifty_two_week_high(Some(Decimal::new(18000, 2)))
            .with_fifty_two_week_low(Some(Decimal::new(11000, 2)))
            .with_vwap(Some(Decimal::new(15050, 2)));

        assert_eq!(data.last_size(), Some(100));
        assert_eq!(data.bid(), Some(Decimal::new(15090, 2)));
        assert_eq!(data.ask(), Some(Decimal::new(15110, 2)));
        assert_eq!(data.bid_size(), Some(500));
        assert_eq!(data.ask_size(), Some(300));
        assert_eq!(data.average_volume(), Some(2_500_000));
        assert_eq!(data.historical_volatility(), Some(Decimal::new(2500, 4)));
        assert_eq!(data.implied_volatility(), Some(Decimal::new(3000, 4)));
        assert_eq!(data.three_minute_volume(), Some(50_000));
        assert_eq!(data.five_minute_volume(), Some(80_000));
        assert_eq!(data.ten_minute_volume(), Some(150_000));
        assert_eq!(data.thirteen_week_high(), Some(Decimal::new(16000, 2)));
        assert_eq!(data.thirteen_week_low(), Some(Decimal::new(13000, 2)));
        assert_eq!(data.twenty_six_week_high(), Some(Decimal::new(17000, 2)));
        assert_eq!(data.twenty_six_week_low(), Some(Decimal::new(12000, 2)));
        assert_eq!(data.fifty_two_week_high(), Some(Decimal::new(18000, 2)));
        assert_eq!(data.fifty_two_week_low(), Some(Decimal::new(11000, 2)));
        assert_eq!(data.vwap(), Some(Decimal::new(15050, 2)));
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
            .with_historical_volatility(Some(Decimal::new(2500, 4)))
            .with_implied_volatility(Some(Decimal::new(3000, 4)))
            .with_three_minute_volume(Some(50_000))
            .with_five_minute_volume(Some(80_000))
            .with_ten_minute_volume(Some(150_000))
            .with_thirteen_week_high(Some(Decimal::new(16000, 2)))
            .with_thirteen_week_low(Some(Decimal::new(13000, 2)))
            .with_twenty_six_week_high(Some(Decimal::new(17000, 2)))
            .with_twenty_six_week_low(Some(Decimal::new(12000, 2)))
            .with_fifty_two_week_high(Some(Decimal::new(18000, 2)))
            .with_fifty_two_week_low(Some(Decimal::new(11000, 2)))
            .with_vwap(Some(Decimal::new(15050, 2)));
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
        assert!(!json.contains("historical_volatility"));
        assert!(!json.contains("implied_volatility"));
        assert!(!json.contains("three_minute"));
        assert!(!json.contains("five_minute"));
        assert!(!json.contains("ten_minute"));
        assert!(!json.contains("thirteen_week"));
        assert!(!json.contains("twenty_six_week"));
        assert!(!json.contains("fifty_two_week"));
        assert!(!json.contains("vwap"));
    }
}
