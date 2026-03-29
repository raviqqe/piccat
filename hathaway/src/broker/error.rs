//! A broker error.

use crate::{StoreError, broker_client::BrokerClientError};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A broker error.
#[derive(Debug, Eq, PartialEq)]
pub enum BrokerError {
    /// A broker client error.
    Client(BrokerClientError),
    /// A database failure.
    // TODO Rename this `Store`.
    Database(String),
}

impl Error for BrokerError {}

impl Display for BrokerError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Client(error) => write!(formatter, "{error}"),
            Self::Database(message) => write!(formatter, "database: {message}"),
        }
    }
}

impl From<BrokerClientError> for BrokerError {
    fn from(error: BrokerClientError) -> Self {
        Self::Client(error)
    }
}

impl From<StoreError> for BrokerError {
    fn from(error: StoreError) -> Self {
        Self::Database(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_client() {
        assert_eq!(
            BrokerError::Client(BrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_database() {
        assert_eq!(
            BrokerError::Database("connection lost".into()).to_string(),
            "database: connection lost",
        );
    }
}
