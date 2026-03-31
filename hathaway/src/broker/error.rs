//! A broker error.

use crate::{JobProcessorError, StoreError, broker_client::BrokerClientError};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A broker error.
#[derive(Debug, Eq, PartialEq)]
pub enum BrokerError {
    /// A broker client error.
    Client(BrokerClientError),
    /// A job processor error.
    JobProcessor(JobProcessorError),
    /// A store error.
    Store(String),
}

impl Error for BrokerError {}

impl Display for BrokerError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Client(error) => write!(formatter, "{error}"),
            Self::JobProcessor(error) => write!(formatter, "job processor: {error}"),
            Self::Store(message) => write!(formatter, "store: {message}"),
        }
    }
}

impl From<BrokerClientError> for BrokerError {
    fn from(error: BrokerClientError) -> Self {
        Self::Client(error)
    }
}

impl From<JobProcessorError> for BrokerError {
    fn from(error: JobProcessorError) -> Self {
        Self::JobProcessor(error)
    }
}

impl From<StoreError> for BrokerError {
    fn from(error: StoreError) -> Self {
        Self::Store(error.to_string())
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
    fn display_store() {
        assert_eq!(
            BrokerError::Store("connection lost".into()).to_string(),
            "store: connection lost",
        );
    }
}
