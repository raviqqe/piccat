//! A cache error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A cache error.
#[derive(Debug, Eq, PartialEq)]
pub enum CacheError {
    /// A connection failure.
    Connection(String),
    /// A serialization failure.
    Serialization(String),
}

impl Error for CacheError {}

impl Display for CacheError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Connection(message) => write!(formatter, "connection: {message}"),
            Self::Serialization(message) => write!(formatter, "serialization: {message}"),
        }
    }
}
