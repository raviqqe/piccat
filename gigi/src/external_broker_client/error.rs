//! A broker client error.

use base64::DecodeError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    num::{ParseIntError, TryFromIntError},
};
use mafty::{CacheError, CurrencyError, JobError, store::StoreError};
use pdf_extract::OutputError;
use rust_decimal::Error as DecimalError;
use tokio::{task::JoinError, time::error::Elapsed};

/// A broker client error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExternalBrokerClientError(String);

impl ExternalBrokerClientError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for ExternalBrokerClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for ExternalBrokerClientError {}

impl From<DecimalError> for ExternalBrokerClientError {
    fn from(error: DecimalError) -> Self {
        Self::new(error)
    }
}

impl From<Elapsed> for ExternalBrokerClientError {
    fn from(error: Elapsed) -> Self {
        Self::new(error)
    }
}

impl From<ParseIntError> for ExternalBrokerClientError {
    fn from(error: ParseIntError) -> Self {
        Self::new(error)
    }
}

impl From<TryFromIntError> for ExternalBrokerClientError {
    fn from(error: TryFromIntError) -> Self {
        Self::new(error)
    }
}

impl From<CurrencyError> for ExternalBrokerClientError {
    fn from(error: CurrencyError) -> Self {
        Self::new(error)
    }
}

impl From<CacheError> for ExternalBrokerClientError {
    fn from(error: CacheError) -> Self {
        Self::new(error)
    }
}

impl From<StoreError> for ExternalBrokerClientError {
    fn from(error: StoreError) -> Self {
        Self::new(error)
    }
}

impl From<JobError> for ExternalBrokerClientError {
    fn from(error: JobError) -> Self {
        Self::new(error)
    }
}

impl From<serde_json::Error> for ExternalBrokerClientError {
    fn from(error: serde_json::Error) -> Self {
        Self::new(error)
    }
}

impl From<DecodeError> for ExternalBrokerClientError {
    fn from(error: DecodeError) -> Self {
        Self::new(error)
    }
}

impl From<OutputError> for ExternalBrokerClientError {
    fn from(error: OutputError) -> Self {
        Self::new(error)
    }
}

impl From<JoinError> for ExternalBrokerClientError {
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
            ExternalBrokerClientError::new("connection refused").to_string(),
            "connection refused",
        );
    }
}
