//! A broker kind.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use serde::{Deserialize, Serialize};

/// A broker kind.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokerKind {
    /// Interactive Brokers.
    InteractiveBrokers,
    /// A stub broker.
    #[cfg(any(test, feature = "test"))]
    Stub,
}

impl Display for BrokerKind {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::InteractiveBrokers => "interactive_brokers",
            #[cfg(any(test, feature = "test"))]
            Self::Stub => "stub",
        })
    }
}

/// A broker kind error.
#[derive(Debug, Eq, PartialEq)]
pub enum BrokerKindError {
    /// A parse error.
    Parse(String),
}

impl Display for BrokerKindError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Parse(value) => write!(formatter, "unknown broker: {value}"),
        }
    }
}

impl Error for BrokerKindError {}

impl FromStr for BrokerKind {
    type Err = BrokerKindError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(match value {
            "interactive_brokers" => Self::InteractiveBrokers,
            #[cfg(any(test, feature = "test"))]
            "stub" => Self::Stub,
            _ => return Err(BrokerKindError::Parse(value.into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_interactive_brokers() {
        assert_eq!(
            BrokerKind::InteractiveBrokers.to_string(),
            "interactive_brokers",
        );
    }

    #[test]
    fn display_stub() {
        assert_eq!(BrokerKind::Stub.to_string(), "stub");
    }

    #[test]
    fn parse_interactive_brokers() {
        assert_eq!(
            "interactive_brokers".parse::<BrokerKind>().unwrap(),
            BrokerKind::InteractiveBrokers,
        );
    }

    #[test]
    fn parse_stub() {
        assert_eq!("stub".parse::<BrokerKind>().unwrap(), BrokerKind::Stub);
    }

    #[test]
    fn reject_unknown_value() {
        assert_eq!(
            "foo".parse::<BrokerKind>().unwrap_err(),
            BrokerKindError::Parse("foo".into()),
        );
    }
}
