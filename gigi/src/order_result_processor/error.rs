//! An order result processor error.

use crate::external_broker_client::ExternalBrokerClientError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use mafty::StoreError;
use uuid::Uuid;

/// An order result processor error.
#[derive(Debug, Eq, PartialEq)]
pub enum OrderResultProcessorError {
    /// A broker client error.
    Client(ExternalBrokerClientError),
    /// A decimal conversion error.
    Decimal(String),
    /// An external order not found.
    ExternalOrderNotFound(String),
    /// An order not found.
    OrderNotFound(Uuid),
    /// A store error.
    Store(StoreError),
    /// The order result stream from the broker client ended unexpectedly.
    StreamEnded,
}

impl Error for OrderResultProcessorError {}

impl Display for OrderResultProcessorError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Client(error) => write!(formatter, "{error}"),
            Self::Decimal(message) => write!(formatter, "{message}"),
            Self::ExternalOrderNotFound(id) => write!(formatter, "external order {id} not found"),
            Self::OrderNotFound(id) => write!(formatter, "order {id} not found"),
            Self::Store(error) => write!(formatter, "store: {error}"),
            Self::StreamEnded => write!(formatter, "order result stream ended"),
        }
    }
}

impl From<ExternalBrokerClientError> for OrderResultProcessorError {
    fn from(error: ExternalBrokerClientError) -> Self {
        Self::Client(error)
    }
}

impl From<rust_decimal::Error> for OrderResultProcessorError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::Decimal(error.to_string())
    }
}

impl From<StoreError> for OrderResultProcessorError {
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
            OrderResultProcessorError::Client(ExternalBrokerClientError::new("refused"))
                .to_string(),
            "refused",
        );
    }

    #[test]
    fn display_decimal() {
        assert_eq!(
            OrderResultProcessorError::Decimal("number too large".into()).to_string(),
            "number too large",
        );
    }

    #[test]
    fn display_external_order_not_found() {
        assert_eq!(
            OrderResultProcessorError::ExternalOrderNotFound("ext-1".into()).to_string(),
            "external order ext-1 not found",
        );
    }

    #[test]
    fn display_order_not_found() {
        let id = Uuid::now_v7();

        assert_eq!(
            OrderResultProcessorError::OrderNotFound(id).to_string(),
            format!("order {id} not found"),
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            OrderResultProcessorError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_stream_ended() {
        assert_eq!(
            OrderResultProcessorError::StreamEnded.to_string(),
            "order result stream ended",
        );
    }
}
