//! A cache error.

use core::fmt::Display;
use thiserror::Error;

/// A cache error.
#[derive(Debug, Eq, Error, PartialEq)]
#[error("{0}")]
pub struct CacheError(String);

impl CacheError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(
            CacheError::new("connection refused").to_string(),
            "connection refused",
        );
    }
}
