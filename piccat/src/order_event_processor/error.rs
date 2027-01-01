//! An order event processor error.

use crate::{external_broker_client::ExternalBrokerClientError, order_ledger::OrderLedgerError};
use piccat_core::StoreError;
use thiserror::Error;

/// An order event processor error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum OrderEventProcessorError {
    /// A broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A decimal conversion error.
    #[error("{0}")]
    Decimal(String),
    /// An external order not found.
    #[error("external order {0} not found")]
    ExternalOrderNotFound(String),
    /// An order ledger error.
    #[error(transparent)]
    OrderLedger(#[from] OrderLedgerError),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// The order event stream from the broker client ended unexpectedly.
    #[error("order event stream ended")]
    StreamEnded,
}

impl From<rust_decimal::Error> for OrderEventProcessorError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::Decimal(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn display_client() {
        assert_eq!(
            OrderEventProcessorError::Client(ExternalBrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_decimal() {
        assert_eq!(
            OrderEventProcessorError::Decimal("number too large".into()).to_string(),
            "number too large",
        );
    }

    #[test]
    fn display_external_order_not_found() {
        assert_eq!(
            OrderEventProcessorError::ExternalOrderNotFound("ext-1".into()).to_string(),
            "external order ext-1 not found",
        );
    }

    #[test]
    fn display_order_ledger() {
        let id = Uuid::now_v7();

        assert_eq!(
            OrderEventProcessorError::OrderLedger(OrderLedgerError::OrderNotFound(id)).to_string(),
            format!("order {id} not found"),
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            OrderEventProcessorError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_stream_ended() {
        assert_eq!(
            OrderEventProcessorError::StreamEnded.to_string(),
            "order event stream ended",
        );
    }
}
