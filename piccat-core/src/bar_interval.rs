//! A bar interval.

mod error;

pub use self::error::BarIntervalError;
use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
    time::Duration,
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
}

impl From<BarInterval> for Duration {
    fn from(interval: BarInterval) -> Self {
        match interval {
            BarInterval::Minute => Self::from_mins(1),
            BarInterval::FiveMinute => Self::from_mins(5),
            BarInterval::FifteenMinute => Self::from_mins(15),
            BarInterval::ThirtyMinute => Self::from_mins(30),
            BarInterval::Hour => Self::from_hours(1),
            BarInterval::FourHour => Self::from_hours(4),
            BarInterval::Day => Self::from_hours(24),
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
    fn convert_minute_to_duration() {
        assert_eq!(Duration::from(BarInterval::Minute), Duration::from_secs(60));
    }

    #[test]
    fn convert_four_hour_to_duration() {
        assert_eq!(
            Duration::from(BarInterval::FourHour),
            Duration::from_secs(4 * 60 * 60),
        );
    }

    #[test]
    fn convert_day_to_duration() {
        assert_eq!(
            Duration::from(BarInterval::Day),
            Duration::from_secs(24 * 60 * 60),
        );
    }

    #[test]
    fn convert_intervals_to_increasing_durations() {
        assert!(
            BarInterval::ALL
                .windows(2)
                .all(|pair| Duration::from(pair[0]) < Duration::from(pair[1])),
        );
    }
}
