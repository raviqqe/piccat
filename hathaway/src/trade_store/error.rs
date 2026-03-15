//! A trade store error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A trade store error.
#[derive(Debug, Eq, PartialEq)]
pub enum StoreError {
    /// A database query failure.
    Query(String),
    /// A connection failure.
    Connection(String),
}

impl Error for StoreError {}

impl Display for StoreError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Query(message) => write!(formatter, "{message}"),
            Self::Connection(message) => write!(formatter, "connection: {message}"),
        }
    }
}
