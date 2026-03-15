//! Market data for a single asset.

use crate::Fundamentals;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// OHLCV market data with optional fundamental metrics.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct MarketData {
    symbol: String,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: u64,
    timestamp: DateTime<Utc>,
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
                    .set_pe_ratio(Decimal::new(2850, 2))
                    .set_eps(Decimal::new(630, 2)),
            ),
        )
    }

    #[test]
    fn create() {
        let data = create_market_data();

        assert_eq!(data.symbol(), "AAPL");
        assert_eq!(data.close(), Decimal::new(15100, 2));
        assert_eq!(data.volume(), 1_000_000);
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
}
