//! An option right.

mod error;

pub use self::error::OptionRightError;
use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use serde::{Deserialize, Serialize};

/// An option right.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionRight {
    /// A right to buy.
    Call,
    /// A right to sell.
    Put,
}

impl Display for OptionRight {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::Call => "call",
            Self::Put => "put",
        })
    }
}

impl FromStr for OptionRight {
    type Err = OptionRightError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(match value {
            "call" => Self::Call,
            "put" => Self::Put,
            _ => return Err(OptionRightError::Parse(value.into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_call() {
        assert_eq!(OptionRight::Call.to_string(), "call");
    }

    #[test]
    fn display_put() {
        assert_eq!(OptionRight::Put.to_string(), "put");
    }

    #[test]
    fn serialize() {
        assert_eq!(
            serde_json::to_string(&OptionRight::Call).unwrap(),
            "\"call\"",
        );
    }

    #[test]
    fn deserialize() {
        assert_eq!(
            serde_json::from_str::<OptionRight>("\"put\"").unwrap(),
            OptionRight::Put,
        );
    }

    #[test]
    fn parse_known_value() {
        assert_eq!("call".parse::<OptionRight>().unwrap(), OptionRight::Call);
        assert_eq!("put".parse::<OptionRight>().unwrap(), OptionRight::Put);
    }

    #[test]
    fn reject_unknown_value() {
        assert_eq!(
            "C".parse::<OptionRight>().unwrap_err(),
            OptionRightError::Parse("C".into()),
        );
    }
}
