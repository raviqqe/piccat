//! A market depth error.

use crate::{
    external_broker_client::ExternalBrokerClientError, subscription_map::SubscriptionMapError,
};
use piccat_core::StoreError;
use thiserror::Error;
use tokio::task::JoinError;

/// A market depth error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum MarketDepthError {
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
}

impl From<JoinError> for MarketDepthError {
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
            MarketDepthError::Client(ExternalBrokerClientError::new("refused")).to_string(),
            "refused",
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

    #[test]
    fn display_subscription_map() {
        assert_eq!(
            MarketDepthError::SubscriptionMap(SubscriptionMapError::LimitReached(3)).to_string(),
            "subscription limit of 3 reached",
        );
    }
}
