use crate::external_broker_client::ExternalBrokerClientError;
use piccat_core::StoreError;
use thiserror::Error;

/// A news subscription error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum NewsSubscriptionError {
    /// An external broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// A broad tape news stream ended.
    #[error("news stream ended")]
    StreamEnded,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_client() {
        assert_eq!(
            NewsSubscriptionError::Client(ExternalBrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            NewsSubscriptionError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_stream_ended() {
        assert_eq!(
            NewsSubscriptionError::StreamEnded.to_string(),
            "news stream ended",
        );
    }
}
