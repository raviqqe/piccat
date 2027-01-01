//! A market data error.

use crate::{
    bar_calculator::BarCalculatorError, external_broker_client::ExternalBrokerClientError,
    subscription_manager::SubscriptionManagerError,
};
use core::time::Duration;
use piccat_core::StoreError;
use thiserror::Error;

/// A market data error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum MarketDataError {
    /// A bar calculator error.
    #[error(transparent)]
    BarCalculator(#[from] BarCalculatorError),
    /// A broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// A subscription manager error.
    #[error(transparent)]
    SubscriptionManager(#[from] SubscriptionManagerError),
    /// An unsupported bar interval.
    #[error("unsupported bar interval: {0:?}")]
    UnsupportedInterval(Duration),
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
    fn display_store() {
        assert_eq!(
            MarketDataError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_subscription_manager() {
        assert_eq!(
            MarketDataError::SubscriptionManager(SubscriptionManagerError::LimitReached(40))
                .to_string(),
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
