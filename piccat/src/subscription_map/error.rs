//! A subscription map error.

use crate::external_broker_client::ExternalBrokerClientError;
use piccat_core::{ContractId, JobError, StoreError};
use thiserror::Error;
use tokio::task::JoinError;

/// A subscription map error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum SubscriptionMapError {
    /// A broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A contract not subscribed.
    #[error("contract {0} not subscribed")]
    ContractNotSubscribed(ContractId),
    /// A job error.
    #[error("job: {0}")]
    Job(#[from] JobError),
    /// A task join error.
    #[error("join: {0}")]
    Join(String),
    /// A subscription limit reached.
    #[error("subscription limit of {0} reached")]
    LimitReached(usize),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
}

impl From<JoinError> for SubscriptionMapError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_client() {
        assert_eq!(
            SubscriptionMapError::Client(ExternalBrokerClientError::new("foo")).to_string(),
            ExternalBrokerClientError::new("foo").to_string(),
        );
    }

    #[test]
    fn display_contract_not_subscribed() {
        assert_eq!(
            SubscriptionMapError::ContractNotSubscribed(ContractId::new(1)).to_string(),
            "contract 1 not subscribed",
        );
    }

    #[test]
    fn display_job() {
        assert_eq!(
            SubscriptionMapError::Job(JobError::Job("foo".into())).to_string(),
            "job: foo",
        );
    }

    #[test]
    fn display_join() {
        assert_eq!(
            SubscriptionMapError::Join("cancelled".into()).to_string(),
            "join: cancelled",
        );
    }

    #[test]
    fn display_limit_reached() {
        assert_eq!(
            SubscriptionMapError::LimitReached(3).to_string(),
            "subscription limit of 3 reached",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            SubscriptionMapError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }
}
