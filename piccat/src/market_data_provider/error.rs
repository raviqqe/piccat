//! A market data error.

use crate::{
    bar_calculator::BarCalculatorError, external_broker_client::ExternalBrokerClientError,
    subscription_map::SubscriptionMapError,
};
use core::time::Duration;
use piccat_core::StoreError;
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
    /// A task join error.
    #[error("join: {0}")]
    Join(String),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// A subscription map error.
    #[error(transparent)]
    SubscriptionMap(#[from] SubscriptionMapError),
    /// An unsupported bar interval.
    #[error("unsupported bar interval: {0:?}")]
    UnsupportedInterval(Duration),
}

impl From<JoinError> for MarketDataError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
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
    fn display_subscription_map() {
        assert_eq!(
            MarketDataError::SubscriptionMap(SubscriptionMapError::LimitReached(40)).to_string(),
            "subscription limit of 40 reached",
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
