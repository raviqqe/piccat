//! A store error.

use crate::{
    broker_kind::BrokerKindError, currency::CurrencyError, order::TimeInForceError,
    order_event::OrderEventKindError, tick_type::TickTypeError,
};
use core::{fmt::Display, num::TryFromIntError};
use thiserror::Error;

/// A store error.
#[derive(Debug, Eq, Error, PartialEq)]
#[error("{0}")]
pub struct StoreError(String);

impl StoreError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

#[cfg(feature = "postgres")]
impl From<tokio_postgres::Error> for StoreError {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::new(error)
    }
}

#[cfg(feature = "postgres")]
impl From<deadpool_postgres::PoolError> for StoreError {
    fn from(error: deadpool_postgres::PoolError) -> Self {
        Self::new(error)
    }
}

#[cfg(feature = "postgres")]
impl From<deadpool_postgres::BuildError> for StoreError {
    fn from(error: deadpool_postgres::BuildError) -> Self {
        Self::new(error)
    }
}

#[cfg(feature = "postgres")]
impl From<refinery::Error> for StoreError {
    fn from(error: refinery::Error) -> Self {
        Self::new(error)
    }
}

#[cfg(feature = "postgres")]
impl From<rustls::Error> for StoreError {
    fn from(error: rustls::Error) -> Self {
        Self::new(error)
    }
}

#[cfg(feature = "postgres")]
impl From<rustls::pki_types::pem::Error> for StoreError {
    fn from(error: rustls::pki_types::pem::Error) -> Self {
        Self::new(error)
    }
}

#[cfg(feature = "postgres")]
impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        Self::new(error)
    }
}

#[cfg(feature = "turso")]
impl From<turso::Error> for StoreError {
    fn from(error: turso::Error) -> Self {
        Self::new(error)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(error: serde_json::Error) -> Self {
        Self::new(error)
    }
}

impl From<rust_decimal::Error> for StoreError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::new(error)
    }
}

impl From<TryFromIntError> for StoreError {
    fn from(error: TryFromIntError) -> Self {
        Self::new(error)
    }
}

impl From<CurrencyError> for StoreError {
    fn from(error: CurrencyError) -> Self {
        Self::new(format!("invalid currency in database: {error}"))
    }
}

impl From<TickTypeError> for StoreError {
    fn from(error: TickTypeError) -> Self {
        Self::new(format!("invalid tick type in database: {error}"))
    }
}

impl From<TimeInForceError> for StoreError {
    fn from(error: TimeInForceError) -> Self {
        Self::new(format!("invalid time in force in database: {error}"))
    }
}

impl From<BrokerKindError> for StoreError {
    fn from(error: BrokerKindError) -> Self {
        Self::new(format!("invalid broker in database: {error}"))
    }
}

impl From<OrderEventKindError> for StoreError {
    fn from(error: OrderEventKindError) -> Self {
        Self::new(format!("invalid order event kind in database: {error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(StoreError::new("query failed").to_string(), "query failed",);
    }
}
