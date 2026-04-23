//! A time in force.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A time in force.
///
/// How long an order remains active before being canceled by the venue.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    /// Active only for the current trading session; any unfilled portion is
    /// canceled at session close.
    Day,
    /// Must fill the full quantity immediately at submission; otherwise the
    /// entire order is canceled.
    FillOrKill,
    /// Fills whatever is immediately available at submission and cancels the
    /// remainder, allowing partial fills.
    ImmediateOrCancel,
}

impl Display for TimeInForce {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::Day => "day",
            Self::FillOrKill => "fill_or_kill",
            Self::ImmediateOrCancel => "immediate_or_cancel",
        })
    }
}

/// A time in force error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TimeInForceError {
    /// A parse error.
    Parse(String),
}

impl Display for TimeInForceError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Parse(value) => write!(formatter, "unknown time in force: {value}"),
        }
    }
}

impl Error for TimeInForceError {}

impl FromStr for TimeInForce {
    type Err = TimeInForceError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(match value {
            "day" => Self::Day,
            "fill_or_kill" => Self::FillOrKill,
            "immediate_or_cancel" => Self::ImmediateOrCancel,
            _ => return Err(TimeInForceError::Parse(value.into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_day() {
        assert_eq!(TimeInForce::Day.to_string(), "day");
    }

    #[test]
    fn display_fill_or_kill() {
        assert_eq!(TimeInForce::FillOrKill.to_string(), "fill_or_kill");
    }

    #[test]
    fn display_immediate_or_cancel() {
        assert_eq!(
            TimeInForce::ImmediateOrCancel.to_string(),
            "immediate_or_cancel",
        );
    }

    #[test]
    fn serialize() {
        assert_eq!(serde_json::to_string(&TimeInForce::Day).unwrap(), "\"day\"");
    }

    #[test]
    fn deserialize() {
        assert_eq!(
            serde_json::from_str::<TimeInForce>("\"fill_or_kill\"").unwrap(),
            TimeInForce::FillOrKill,
        );
    }

    #[test]
    fn parse_known_value() {
        assert_eq!(
            "immediate_or_cancel".parse::<TimeInForce>().unwrap(),
            TimeInForce::ImmediateOrCancel,
        );
    }

    #[test]
    fn reject_unknown_value() {
        assert_eq!(
            "gtc".parse::<TimeInForce>().unwrap_err(),
            TimeInForceError::Parse("gtc".into()),
        );
    }
}
