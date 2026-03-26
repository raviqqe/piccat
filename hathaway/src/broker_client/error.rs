//! A broker client error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use rust_decimal::Error as DecimalError;
use tokio::time::error::Elapsed;

/// A broker client error.
#[derive(Debug, PartialEq)]
pub enum BrokerClientError {
    /// A connection failure.
    Connection(String),
    /// A decimal parse failure.
    DecimalParse(DecimalError),
    /// An order rejection.
    OrderRejected(String),
    /// An other error.
    Other(String),
    /// A timeout.
    Timeout(String),
}

impl Error for BrokerClientError {}

impl Display for BrokerClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Connection(message) => write!(formatter, "{message}"),
            Self::DecimalParse(error) => write!(formatter, "decimal parse: {error}"),
            Self::OrderRejected(reason) => write!(formatter, "order rejected: {reason}"),
            Self::Other(message) => write!(formatter, "{message}"),
            Self::Timeout(message) => write!(formatter, "timeout: {message}"),
        }
    }
}

impl From<DecimalError> for BrokerClientError {
    fn from(error: DecimalError) -> Self {
        Self::DecimalParse(error)
    }
}

impl From<Elapsed> for BrokerClientError {
    fn from(error: Elapsed) -> Self {
        Self::Timeout(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn display_decimal_parse() {
        let error: BrokerClientError = "not_a_number".parse::<Decimal>().unwrap_err().into();

        assert!(error.to_string().starts_with("decimal parse:"));
    }

    #[test]
    fn display_rejection() {
        assert_eq!(
            BrokerClientError::OrderRejected("insufficient margin".into()).to_string(),
            "order rejected: insufficient margin",
        );
    }
}
