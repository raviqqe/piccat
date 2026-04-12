//! A broker client error.

use crate::currency::CurrencyError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    num::TryFromIntError,
};
use rust_decimal::Error as DecimalError;
use tokio::time::error::Elapsed;

/// A broker client error.
#[derive(Debug, Eq, PartialEq)]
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
