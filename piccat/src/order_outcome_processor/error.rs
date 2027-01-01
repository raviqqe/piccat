//! An order outcome processor error.

use crate::external_broker_client::ExternalBrokerClientError;
use piccat_core::StoreError;
use thiserror::Error;
use uuid::Uuid;

/// An order outcome processor error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum OrderOutcomeProcessorError {
    /// A broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A decimal conversion error.
    #[error("{0}")]
    Decimal(String),
    /// An external order not found.
    #[error("external order {0} not found")]
    ExternalOrderNotFound(String),
    /// An order not found.
    #[error("order {0} not found")]
    OrderNotFound(Uuid),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// The order outcome stream from the broker client ended unexpectedly.
    #[error("order outcome stream ended")]
    StreamEnded,
}

impl From<rust_decimal::Error> for OrderOutcomeProcessorError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::Decimal(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_client() {
        assert_eq!(
            OrderOutcomeProcessorError::Client(ExternalBrokerClientError::new("refused"))
                .to_string(),
            "refused",
        );
    }

    #[test]
    fn display_decimal() {
        assert_eq!(
            OrderOutcomeProcessorError::Decimal("number too large".into()).to_string(),
            "number too large",
        );
    }

    #[test]
    fn display_external_order_not_found() {
        assert_eq!(
            OrderOutcomeProcessorError::ExternalOrderNotFound("ext-1".into()).to_string(),
            "external order ext-1 not found",
        );
    }

    #[test]
    fn display_order_not_found() {
        let id = Uuid::now_v7();

        assert_eq!(
            OrderOutcomeProcessorError::OrderNotFound(id).to_string(),
            format!("order {id} not found"),
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            OrderOutcomeProcessorError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_stream_ended() {
        assert_eq!(
            OrderOutcomeProcessorError::StreamEnded.to_string(),
            "order outcome stream ended",
        );
    }
}
