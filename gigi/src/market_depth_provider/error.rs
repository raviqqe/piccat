//! A market depth error.

use crate::external_broker_client::ExternalBrokerClientError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use mafty::{ContractId, JobError, StoreError};
use tokio::task::JoinError;

/// A market depth error.
#[derive(Debug, Eq, PartialEq)]
pub enum MarketDepthError {
    /// A broker client error.
    Client(ExternalBrokerClientError),
    /// A contract not subscribed.
    ContractNotSubscribed(ContractId),
    /// A job error.
    Job(JobError),
    /// A task join error.
    Join(String),
    /// A store error.
    Store(StoreError),
}

impl Error for MarketDepthError {}

impl Display for MarketDepthError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Client(error) => write!(formatter, "{error}"),
            Self::ContractNotSubscribed(contract_id) => {
                write!(formatter, "contract {contract_id} not subscribed")
            }
            Self::Job(error) => write!(formatter, "job: {error}"),
            Self::Join(message) => write!(formatter, "join: {message}"),
            Self::Store(error) => write!(formatter, "store: {error}"),
        }
    }
}

impl From<ExternalBrokerClientError> for MarketDepthError {
    fn from(error: ExternalBrokerClientError) -> Self {
        Self::Client(error)
    }
}

impl From<JobError> for MarketDepthError {
    fn from(error: JobError) -> Self {
        Self::Job(error)
    }
}

impl From<JoinError> for MarketDepthError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

impl From<StoreError> for MarketDepthError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_client() {
        assert_eq!(
            MarketDepthError::Client(ExternalBrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_contract_not_subscribed() {
        assert_eq!(
            MarketDepthError::ContractNotSubscribed(ContractId::new(42)).to_string(),
            "contract 42 not subscribed",
        );
    }

    #[test]
    fn display_job() {
        assert_eq!(
            MarketDepthError::Job(JobError::Job("boom".into())).to_string(),
            "job: boom",
        );
    }

    #[test]
    fn display_join() {
        assert_eq!(
            MarketDepthError::Join("cancelled".into()).to_string(),
            "join: cancelled",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            MarketDepthError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }
}
