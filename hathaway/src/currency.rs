//! A currency.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A currency.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    Deserialize,
    Eq,
    Hash,
    JsonSchema,
    Ord,
    PartialEq,
    PartialOrd,
    Serialize,
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Currency {
    /// Canadian dollar.
    Cad,
    /// Euro.
    Eur,
    /// Japanese yen.
    Jpy,
    /// US dollar.
    #[default]
    Usd,
}

impl Currency {
    /// All currencies.
    pub const ALL: &[Self] = &[Self::Cad, Self::Eur, Self::Jpy, Self::Usd];
}

impl Display for Currency {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::Cad => "CAD",
            Self::Eur => "EUR",
            Self::Jpy => "JPY",
            Self::Usd => "USD",
        })
    }
}

/// A currency error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CurrencyError {
    /// A parse error.
    Parse(String),
}

impl Display for CurrencyError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Parse(code) => write!(formatter, "unknown currency: {code}"),
        }
    }
}

impl Error for CurrencyError {}

impl FromStr for Currency {
    type Err = CurrencyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "CAD" => Ok(Self::Cad),
            "EUR" => Ok(Self::Eur),
            "JPY" => Ok(Self::Jpy),
            "USD" => Ok(Self::Usd),
            _ => Err(CurrencyError::Parse(value.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_all() {
        assert_eq!(
            Currency::ALL,
            &[Currency::Cad, Currency::Eur, Currency::Jpy, Currency::Usd],
        );
    }

    #[test]
    fn display_uppercase_code() {
        assert_eq!(Currency::Cad.to_string(), "CAD");
        assert_eq!(Currency::Eur.to_string(), "EUR");
        assert_eq!(Currency::Jpy.to_string(), "JPY");
        assert_eq!(Currency::Usd.to_string(), "USD");
    }

    #[test]
    fn serialize() {
        assert_eq!(serde_json::to_string(&Currency::Usd).unwrap(), "\"USD\"");
    }

    #[test]
    fn deserialize() {
        assert_eq!(
            serde_json::from_str::<Currency>("\"JPY\"").unwrap(),
            Currency::Jpy,
        );
    }

    #[test]
    fn parse_known_code() {
        assert_eq!("CAD".parse::<Currency>().unwrap(), Currency::Cad);
        assert_eq!("EUR".parse::<Currency>().unwrap(), Currency::Eur);
        assert_eq!("JPY".parse::<Currency>().unwrap(), Currency::Jpy);
        assert_eq!("USD".parse::<Currency>().unwrap(), Currency::Usd);
    }

    #[test]
    fn reject_unknown_code() {
        assert_eq!(
            "XYZ".parse::<Currency>().unwrap_err(),
            CurrencyError::Parse("XYZ".into()),
        );
    }

    #[test]
    fn reject_lowercase_code() {
        assert!("usd".parse::<Currency>().is_err());
    }

    #[test]
    fn order_alphabetically() {
        assert!(Currency::Cad < Currency::Eur);
        assert!(Currency::Eur < Currency::Jpy);
        assert!(Currency::Jpy < Currency::Usd);
    }
}
