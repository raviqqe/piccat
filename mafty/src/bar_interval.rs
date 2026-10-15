//! A bar interval.

mod error;

pub use self::error::BarIntervalError;
use chrono::{DateTime, Duration, Utc};
use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A bar interval.
#[derive(
    Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, Ord, PartialEq, PartialOrd, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BarInterval {
    /// A one-minute bar.
    Minute,
    /// A five-minute bar.
    FiveMinute,
    /// A fifteen-minute bar.
    FifteenMinute,
    /// A thirty-minute bar.
    ThirtyMinute,
    /// A one-hour bar.
    Hour,
    /// A four-hour bar.
    FourHour,
    /// A one-day bar.
    Day,
}

impl BarInterval {
    /// Every interval.
    pub const ALL: [Self; 7] = [
        Self::Minute,
        Self::FiveMinute,
        Self::FifteenMinute,
        Self::ThirtyMinute,
        Self::Hour,
        Self::FourHour,
        Self::Day,
    ];

    /// Aligns a timestamp to an open time.
    pub fn floor(self, time: DateTime<Utc>) -> Result<DateTime<Utc>, BarIntervalError> {
        let timestamp = time.timestamp();

        DateTime::from_timestamp(timestamp - timestamp.rem_euclid(self.seconds()), 0)
            .ok_or(BarIntervalError::OutOfRange(timestamp))
    }

    /// Returns a next open time.
    pub fn next(self, opened_at: DateTime<Utc>) -> DateTime<Utc> {
        opened_at + Duration::seconds(self.seconds())
    }

    /// Returns a length in seconds.
    pub const fn seconds(self) -> i64 {
        match self {
            Self::Minute => 60,
            Self::FiveMinute => 5 * 60,
            Self::FifteenMinute => 15 * 60,
            Self::ThirtyMinute => 30 * 60,
            Self::Hour => 60 * 60,
            Self::FourHour => 4 * 60 * 60,
            Self::Day => 24 * 60 * 60,
        }
    }
}

impl Display for BarInterval {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::Minute => "minute",
            Self::FiveMinute => "five_minute",
            Self::FifteenMinute => "fifteen_minute",
            Self::ThirtyMinute => "thirty_minute",
            Self::Hour => "hour",
            Self::FourHour => "four_hour",
            Self::Day => "day",
        })
    }
}

impl FromStr for BarInterval {
    type Err = BarIntervalError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(match value {
            "minute" => Self::Minute,
            "five_minute" => Self::FiveMinute,
            "fifteen_minute" => Self::FifteenMinute,
            "thirty_minute" => Self::ThirtyMinute,
            "hour" => Self::Hour,
            "four_hour" => Self::FourHour,
            "day" => Self::Day,
            _ => return Err(BarIntervalError::Parse(value.into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn time(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
            .unwrap()
    }

    #[test]
    fn display_minute() {
        assert_eq!(BarInterval::Minute.to_string(), "minute");
    }

    #[test]
    fn display_five_minute() {
        assert_eq!(BarInterval::FiveMinute.to_string(), "five_minute");
    }

    #[test]
    fn display_day() {
        assert_eq!(BarInterval::Day.to_string(), "day");
    }

    #[test]
    fn parse_known_value() {
        assert_eq!(
            "fifteen_minute".parse::<BarInterval>().unwrap(),
            BarInterval::FifteenMinute,
        );
    }

    #[test]
    fn reject_unknown_value() {
        assert_eq!(
            "weekly".parse::<BarInterval>().unwrap_err(),
            BarIntervalError::Parse("weekly".into()),
        );
    }

    #[test]
    fn round_trip_display_parse() {
        for interval in BarInterval::ALL {
            assert_eq!(interval.to_string().parse(), Ok(interval));
        }
    }

    #[test]
    fn serialize_as_displayed_name() {
        for interval in BarInterval::ALL {
            assert_eq!(
                serde_json::to_value(interval).unwrap(),
                serde_json::Value::String(interval.to_string()),
            );
        }
    }

    #[test]
    fn floor_to_minute_boundary() {
        assert_eq!(
            BarInterval::Minute
                .floor(time(2026, 5, 21, 14, 37, 42))
                .unwrap(),
            time(2026, 5, 21, 14, 37, 0),
        );
    }

    #[test]
    fn floor_to_five_minute_boundary() {
        assert_eq!(
            BarInterval::FiveMinute
                .floor(time(2026, 5, 21, 14, 37, 42))
                .unwrap(),
            time(2026, 5, 21, 14, 35, 0),
        );
    }

    #[test]
    fn floor_to_fifteen_minute_boundary() {
        assert_eq!(
            BarInterval::FifteenMinute
                .floor(time(2026, 5, 21, 14, 47, 42))
                .unwrap(),
            time(2026, 5, 21, 14, 45, 0),
        );
    }

    #[test]
    fn floor_to_thirty_minute_boundary() {
        assert_eq!(
            BarInterval::ThirtyMinute
                .floor(time(2026, 5, 21, 14, 47, 42))
                .unwrap(),
            time(2026, 5, 21, 14, 30, 0),
        );
    }

    #[test]
    fn floor_to_hour_boundary() {
        assert_eq!(
            BarInterval::Hour
                .floor(time(2026, 5, 21, 14, 37, 42))
                .unwrap(),
            time(2026, 5, 21, 14, 0, 0),
        );
    }

    #[test]
    fn floor_to_four_hour_boundary() {
        assert_eq!(
            BarInterval::FourHour
                .floor(time(2026, 5, 21, 14, 37, 42))
                .unwrap(),
            time(2026, 5, 21, 12, 0, 0),
        );
    }

    #[test]
    fn floor_to_day_boundary() {
        assert_eq!(
            BarInterval::Day
                .floor(time(2026, 5, 21, 14, 37, 42))
                .unwrap(),
            time(2026, 5, 21, 0, 0, 0),
        );
    }

    #[test]
    fn floor_idempotently() {
        let aligned = time(2026, 5, 21, 14, 0, 0);
        assert_eq!(BarInterval::Hour.floor(aligned).unwrap(), aligned);
    }

    #[test]
    fn advance_to_next_bucket() {
        assert_eq!(
            BarInterval::Hour.next(time(2026, 5, 21, 14, 0, 0)),
            time(2026, 5, 21, 15, 0, 0),
        );
        assert_eq!(
            BarInterval::Day.next(time(2026, 5, 21, 0, 0, 0)),
            time(2026, 5, 22, 0, 0, 0),
        );
    }
}
