//! A tick type.

mod error;

pub use self::error::TickTypeError;
use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A tick type.
#[derive(
    Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, Ord, PartialEq, PartialOrd, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TickType {
    /// An ask price or size.
    Ask,
    /// An average daily volume.
    AverageVolume,
    /// A bid price or size.
    Bid,
    /// A closing price.
    Close,
    /// A 52-week high.
    FiftyTwoWeekHigh,
    /// A 52-week low.
    FiftyTwoWeekLow,
    /// A 5-minute volume.
    FiveMinuteVolume,
    /// A session high.
    High,
    /// A 30-day historical volatility.
    HistoricalVolatility,
    /// A 30-day implied volatility.
    ImpliedVolatility,
    /// A last traded price.
    Last,
    /// A session low.
    Low,
    /// An opening price.
    Open,
    /// A 10-minute volume.
    TenMinuteVolume,
    /// A 13-week high.
    ThirteenWeekHigh,
    /// A 13-week low.
    ThirteenWeekLow,
    /// A 3-minute volume.
    ThreeMinuteVolume,
    /// A 26-week high.
    TwentySixWeekHigh,
    /// A 26-week low.
    TwentySixWeekLow,
    /// A trading volume.
    Volume,
    /// A volume-weighted average price.
    Vwap,
}

impl Display for TickType {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Ask => write!(formatter, "ask"),
            Self::AverageVolume => write!(formatter, "average_volume"),
            Self::Bid => write!(formatter, "bid"),
            Self::Close => write!(formatter, "close"),
            Self::FiftyTwoWeekHigh => write!(formatter, "fifty_two_week_high"),
            Self::FiftyTwoWeekLow => write!(formatter, "fifty_two_week_low"),
            Self::FiveMinuteVolume => write!(formatter, "five_minute_volume"),
            Self::High => write!(formatter, "high"),
            Self::HistoricalVolatility => write!(formatter, "historical_volatility"),
            Self::ImpliedVolatility => write!(formatter, "implied_volatility"),
            Self::Last => write!(formatter, "last"),
            Self::Low => write!(formatter, "low"),
            Self::Open => write!(formatter, "open"),
            Self::TenMinuteVolume => write!(formatter, "ten_minute_volume"),
            Self::ThirteenWeekHigh => write!(formatter, "thirteen_week_high"),
            Self::ThirteenWeekLow => write!(formatter, "thirteen_week_low"),
            Self::ThreeMinuteVolume => write!(formatter, "three_minute_volume"),
            Self::TwentySixWeekHigh => write!(formatter, "twenty_six_week_high"),
            Self::TwentySixWeekLow => write!(formatter, "twenty_six_week_low"),
            Self::Volume => write!(formatter, "volume"),
            Self::Vwap => write!(formatter, "vwap"),
        }
    }
}

impl FromStr for TickType {
    type Err = TickTypeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "ask" => Ok(Self::Ask),
            "average_volume" => Ok(Self::AverageVolume),
            "bid" => Ok(Self::Bid),
            "close" => Ok(Self::Close),
            "fifty_two_week_high" => Ok(Self::FiftyTwoWeekHigh),
            "fifty_two_week_low" => Ok(Self::FiftyTwoWeekLow),
            "five_minute_volume" => Ok(Self::FiveMinuteVolume),
            "high" => Ok(Self::High),
            "historical_volatility" => Ok(Self::HistoricalVolatility),
            "implied_volatility" => Ok(Self::ImpliedVolatility),
            "last" => Ok(Self::Last),
            "low" => Ok(Self::Low),
            "open" => Ok(Self::Open),
            "ten_minute_volume" => Ok(Self::TenMinuteVolume),
            "thirteen_week_high" => Ok(Self::ThirteenWeekHigh),
            "thirteen_week_low" => Ok(Self::ThirteenWeekLow),
            "three_minute_volume" => Ok(Self::ThreeMinuteVolume),
            "twenty_six_week_high" => Ok(Self::TwentySixWeekHigh),
            "twenty_six_week_low" => Ok(Self::TwentySixWeekLow),
            "volume" => Ok(Self::Volume),
            "vwap" => Ok(Self::Vwap),
            _ => Err(TickTypeError::Parse),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(TickType::Ask.to_string(), "ask");
        assert_eq!(TickType::Close.to_string(), "close");
        assert_eq!(
            TickType::FiftyTwoWeekHigh.to_string(),
            "fifty_two_week_high"
        );
    }

    #[test]
    fn parse_valid() {
        assert_eq!("ask".parse(), Ok(TickType::Ask));
        assert_eq!("close".parse(), Ok(TickType::Close));
        assert_eq!(
            "fifty_two_week_high".parse(),
            Ok(TickType::FiftyTwoWeekHigh),
        );
    }

    #[test]
    fn parse_invalid() {
        assert_eq!("unknown".parse::<TickType>(), Err(TickTypeError::Parse));
    }

    #[test]
    fn round_trip_display_parse() {
        let types = [
            TickType::Ask,
            TickType::AverageVolume,
            TickType::Bid,
            TickType::Close,
            TickType::FiftyTwoWeekHigh,
            TickType::FiftyTwoWeekLow,
            TickType::FiveMinuteVolume,
            TickType::High,
            TickType::HistoricalVolatility,
            TickType::ImpliedVolatility,
            TickType::Last,
            TickType::Low,
            TickType::Open,
            TickType::TenMinuteVolume,
            TickType::ThirteenWeekHigh,
            TickType::ThirteenWeekLow,
            TickType::ThreeMinuteVolume,
            TickType::TwentySixWeekHigh,
            TickType::TwentySixWeekLow,
            TickType::Volume,
            TickType::Vwap,
        ];

        for tick_type in types {
            assert_eq!(tick_type.to_string().parse(), Ok(tick_type));
        }
    }

    #[test]
    fn round_trip_json() {
        let tick_type = TickType::FiftyTwoWeekHigh;
        let json = serde_json::to_string(&tick_type).unwrap();
        let deserialized: TickType = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, tick_type);
    }
}
