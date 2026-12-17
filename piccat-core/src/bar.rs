//! A bar.

use core::time::Duration;
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A bar.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Bar {
    interval: Duration,
    opened_at: Timestamp,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: u64,
    trade_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vwap: Option<Decimal>,
}

impl Bar {
    /// Creates a bar.
    #[expect(clippy::too_many_arguments)]
    pub const fn new(
        interval: Duration,
        opened_at: Timestamp,
        open: Decimal,
        high: Decimal,
        low: Decimal,
        close: Decimal,
        volume: u64,
        trade_count: u32,
    ) -> Self {
        Self {
            interval,
            opened_at,
            open,
            high,
            low,
            close,
            volume,
            trade_count,
            vwap: None,
        }
    }

    /// Returns an interval.
    pub const fn interval(&self) -> Duration {
        self.interval
    }

    /// Returns an open time.
    pub const fn opened_at(&self) -> Timestamp {
        self.opened_at
    }

    /// Returns an open price.
    pub const fn open(&self) -> Decimal {
        self.open
    }

    /// Returns a high price.
    pub const fn high(&self) -> Decimal {
        self.high
    }

    /// Returns a low price.
    pub const fn low(&self) -> Decimal {
        self.low
    }

    /// Returns a close price.
    pub const fn close(&self) -> Decimal {
        self.close
    }

    /// Returns a traded volume.
    pub const fn volume(&self) -> u64 {
        self.volume
    }

    /// Returns a trade count.
    pub const fn trade_count(&self) -> u32 {
        self.trade_count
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

    fn sample_time() -> Timestamp {
        "2026-05-21T00:00:00Z".parse().unwrap()
    }

    fn sample_bar() -> Bar {
        Bar::new(
            Duration::from_hours(24),
            sample_time(),
            Decimal::new(15000, 2),
            Decimal::new(15200, 2),
            Decimal::new(14900, 2),
            Decimal::new(15100, 2),
            1_000_000,
            5_000,
        )
    }

    #[test]
    fn read_fields() {
        let bar = sample_bar();

        assert_eq!(bar.interval(), Duration::from_hours(24));
        assert_eq!(bar.opened_at(), sample_time());
        assert_eq!(bar.open(), Decimal::new(15000, 2));
        assert_eq!(bar.high(), Decimal::new(15200, 2));
        assert_eq!(bar.low(), Decimal::new(14900, 2));
        assert_eq!(bar.close(), Decimal::new(15100, 2));
        assert_eq!(bar.volume(), 1_000_000);
        assert_eq!(bar.trade_count(), 5_000);
        assert_eq!(bar.vwap(), None);
    }

    #[test]
    fn set_vwap() {
        assert_eq!(
            sample_bar().with_vwap(Some(Decimal::new(15050, 2))).vwap(),
            Some(Decimal::new(15050, 2)),
        );
    }

    #[test]
    fn round_trip_json() {
        let bar = sample_bar();

        assert_eq!(
            serde_json::from_str::<Bar>(&serde_json::to_string(&bar).unwrap()).unwrap(),
            bar,
        );
    }

    #[test]
    fn round_trip_json_with_vwap() {
        let bar = sample_bar().with_vwap(Some(Decimal::new(15050, 2)));

        assert_eq!(
            serde_json::from_str::<Bar>(&serde_json::to_string(&bar).unwrap()).unwrap(),
            bar,
        );
    }

    #[test]
    fn skip_missing_vwap_in_json() {
        assert!(
            !serde_json::to_string(&sample_bar())
                .unwrap()
                .contains("vwap")
        );
    }
}
