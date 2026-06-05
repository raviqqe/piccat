use crate::external_broker_client::ExternalBrokerClientError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use mafty::StoreError;

/// A broad news subscription error.
#[derive(Debug, Eq, PartialEq)]
pub enum BroadNewsSubscriptionError {
    /// An external broker client error.
    Client(ExternalBrokerClientError),
    /// A store error.
    Store(StoreError),
    /// A broad tape news stream ended.
    StreamEnded,
}

impl Error for BroadNewsSubscriptionError {}

impl Display for BroadNewsSubscriptionError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Client(error) => write!(formatter, "{error}"),
            Self::Store(error) => write!(formatter, "store: {error}"),
            Self::StreamEnded => write!(formatter, "news stream ended"),
        }
    }
}

impl From<ExternalBrokerClientError> for BroadNewsSubscriptionError {
    fn from(error: ExternalBrokerClientError) -> Self {
        Self::Client(error)
    }
}

impl From<StoreError> for BroadNewsSubscriptionError {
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
            BroadNewsSubscriptionError::Client(ExternalBrokerClientError::new("refused"))
                .to_string(),
            "refused",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            BroadNewsSubscriptionError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_stream_ended() {
        assert_eq!(
            BroadNewsSubscriptionError::StreamEnded.to_string(),
            "news stream ended",
        );
    }
}
