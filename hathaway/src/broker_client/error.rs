//! A broker client error.

use crate::{CacheError, currency::CurrencyError};
use base64::DecodeError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    num::{ParseIntError, TryFromIntError},
};
use pdf_extract::OutputError;
use rust_decimal::Error as DecimalError;
use tokio::{task::JoinError, time::error::Elapsed};

/// A broker client error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BrokerClientError(String);

impl BrokerClientError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for BrokerClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for BrokerClientError {}

impl From<DecimalError> for BrokerClientError {
    fn from(error: DecimalError) -> Self {
        Self::new(error)
    }
}

impl From<Elapsed> for BrokerClientError {
    fn from(error: Elapsed) -> Self {
        Self::new(error)
    }
}

impl From<ParseIntError> for BrokerClientError {
    fn from(error: ParseIntError) -> Self {
        Self::new(error)
    }
}

impl From<TryFromIntError> for BrokerClientError {
    fn from(error: TryFromIntError) -> Self {
        Self::new(error)
    }
}

impl From<CurrencyError> for BrokerClientError {
    fn from(error: CurrencyError) -> Self {
        Self::new(error)
    }
}

impl From<CacheError> for BrokerClientError {
    fn from(error: CacheError) -> Self {
        Self::new(error)
    }
}

impl From<serde_json::Error> for BrokerClientError {
    fn from(error: serde_json::Error) -> Self {
        Self::new(error)
    }
}

impl From<DecodeError> for BrokerClientError {
    fn from(error: DecodeError) -> Self {
        Self::new(error)
    }
}

impl From<OutputError> for BrokerClientError {
    fn from(error: OutputError) -> Self {
        Self::new(error)
    }
}

impl From<JoinError> for BrokerClientError {
    fn from(error: JoinError) -> Self {
        Self::new(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(
            BrokerClientError::new("connection refused").to_string(),
            "connection refused",
        );
    }
}
