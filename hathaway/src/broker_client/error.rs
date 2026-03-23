//! A broker error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use rust_decimal::Error as DecimalError;
use tokio::time::error::Elapsed;

/// A broker error.
#[derive(Debug, PartialEq)]
pub enum BrokerError {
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

impl Error for BrokerError {}

impl Display for BrokerError {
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

impl From<DecimalError> for BrokerError {
    fn from(error: DecimalError) -> Self {
        Self::DecimalParse(error)
    }
}

impl From<Elapsed> for BrokerError {
    fn from(error: Elapsed) -> Self {
        Self::Timeout(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_decimal_parse() {
        let error: BrokerError = "not_a_number"
            .parse::<rust_decimal::Decimal>()
            .unwrap_err()
            .into();

        assert!(error.to_string().starts_with("decimal parse:"));
    }

    #[test]
    fn display_rejection() {
        assert_eq!(
            BrokerError::OrderRejected("insufficient margin".into()).to_string(),
            "order rejected: insufficient margin",
        );
    }
}
