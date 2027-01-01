//! A contract news provider error.

use crate::{
    external_broker_client::ExternalBrokerClientError,
    subscription_manager::SubscriptionManagerError,
};
use piccat_core::StoreError;
use thiserror::Error;

/// A contract news provider error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ContractNewsError {
    /// A broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// A subscription manager error.
    #[error(transparent)]
    SubscriptionManager(#[from] SubscriptionManagerError),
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
    fn display_store() {
        assert_eq!(
            ContractNewsError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_subscription_manager() {
        assert_eq!(
            ContractNewsError::SubscriptionManager(SubscriptionManagerError::LimitReached(20))
                .to_string(),
            "subscription limit of 20 reached",
        );
    }
}
