//! A contract news provider error.

use crate::{
    external_broker_client::ExternalBrokerClientError, subscription_map::SubscriptionMapError,
};
use piccat_core::{ContractId, JobError, StoreError};
use thiserror::Error;
use tokio::task::JoinError;

/// A contract news provider error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ContractNewsError {
    /// A broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A contract not subscribed.
    #[error("contract {0} news not subscribed")]
    ContractNotSubscribed(ContractId),
    /// A job error.
    #[error("job: {0}")]
    Job(#[from] JobError),
    /// A task join error.
    #[error("join: {0}")]
    Join(String),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// A subscription limit reached.
    #[error("contract news subscription limit of {0} reached")]
    SubscriptionLimitReached(usize),
}

impl From<JoinError> for ContractNewsError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

impl From<SubscriptionMapError> for ContractNewsError {
    fn from(error: SubscriptionMapError) -> Self {
        match error {
            SubscriptionMapError::Client(error) => error.into(),
            SubscriptionMapError::ContractNotSubscribed(id) => Self::ContractNotSubscribed(id),
            SubscriptionMapError::Job(error) => error.into(),
            SubscriptionMapError::Join(error) => Self::Join(error),
            SubscriptionMapError::LimitReached(limit) => Self::SubscriptionLimitReached(limit),
            SubscriptionMapError::Store(error) => error.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_client() {
        assert_eq!(
            ContractNewsError::Client(ExternalBrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_contract_not_subscribed() {
        assert_eq!(
            ContractNewsError::ContractNotSubscribed(ContractId::new(42)).to_string(),
            "contract 42 news not subscribed",
        );
    }

    #[test]
    fn display_job() {
        assert_eq!(
            ContractNewsError::Job(JobError::Job("boom".into())).to_string(),
            "job: boom",
        );
    }

    #[test]
    fn display_join() {
        assert_eq!(
            ContractNewsError::Join("cancelled".into()).to_string(),
            "join: cancelled",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            ContractNewsError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_subscription_limit_reached() {
        assert_eq!(
            ContractNewsError::SubscriptionLimitReached(20).to_string(),
            "contract news subscription limit of 20 reached",
        );
    }
}
