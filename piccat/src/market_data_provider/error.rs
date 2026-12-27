//! A market data error.

use crate::{
    bar_calculator::BarCalculatorError, external_broker_client::ExternalBrokerClientError,
    shared_subscription_map::SharedSubscriptionError,
};
use core::time::Duration;
use piccat_core::{ContractId, JobError, StoreError};
use thiserror::Error;
use tokio::task::JoinError;

/// A market data error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum MarketDataError {
    /// A bar calculator error.
    #[error(transparent)]
    BarCalculator(#[from] BarCalculatorError),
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
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// A subscription limit reached.
    #[error("market data subscription limit of {0} reached")]
    SubscriptionLimitReached(usize),
    /// An unsupported bar interval.
    #[error("unsupported bar interval: {0:?}")]
    UnsupportedInterval(Duration),
}

impl From<JoinError> for MarketDataError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

impl From<SharedSubscriptionError> for MarketDataError {
    fn from(error: SharedSubscriptionError) -> Self {
        match error {
            SharedSubscriptionError::Client(error) => error.into(),
            SharedSubscriptionError::ContractNotSubscribed(id) => Self::ContractNotSubscribed(id),
            SharedSubscriptionError::Job(error) => error.into(),
            SharedSubscriptionError::Join(error) => Self::Join(error),
            SharedSubscriptionError::LimitReached(limit) => Self::SubscriptionLimitReached(limit),
            SharedSubscriptionError::Store(error) => error.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_bar_calculator() {
        assert_eq!(
            MarketDataError::BarCalculator(BarCalculatorError::Store(StoreError::new(
                "query failed"
            )))
            .to_string(),
            "query failed",
        );
    }

    #[test]
    fn display_client() {
        assert_eq!(
            MarketDataError::Client(ExternalBrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_contract_not_subscribed() {
        assert_eq!(
            MarketDataError::ContractNotSubscribed(ContractId::new(42)).to_string(),
            "contract 42 not subscribed",
        );
    }

    #[test]
    fn display_job() {
        assert_eq!(
            MarketDataError::Job(JobError::Job("boom".into())).to_string(),
            "job: boom",
        );
    }

    #[test]
    fn display_join() {
        assert_eq!(
            MarketDataError::Join("cancelled".into()).to_string(),
            "join: cancelled",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            MarketDataError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_subscription_limit_reached() {
        assert_eq!(
            MarketDataError::SubscriptionLimitReached(40).to_string(),
            "market data subscription limit of 40 reached",
        );
    }

    #[test]
    fn display_unsupported_interval() {
        assert_eq!(
            MarketDataError::UnsupportedInterval(Duration::from_mins(2)).to_string(),
            "unsupported bar interval: 120s",
        );
    }
}
