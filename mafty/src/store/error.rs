//! A store error.

use crate::{
    broker_kind::BrokerKindError, currency::CurrencyError, tick_type::TickTypeError,
    time_in_force::TimeInForceError,
};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    num::TryFromIntError,
};

/// A store error.
#[derive(Debug, Eq, PartialEq)]
pub struct StoreError(String);

impl StoreError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for StoreError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for StoreError {}

#[cfg(feature = "postgres")]
impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::new(error)
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(StoreError::new("query failed").to_string(), "query failed",);
    }
}
