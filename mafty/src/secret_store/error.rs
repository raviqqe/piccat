//! A secret store error.

use core::fmt::Display;
use thiserror::Error;

/// A secret store error.
#[derive(Debug, Eq, Error, PartialEq)]
#[error("{0}")]
pub struct SecretError(String);

impl SecretError {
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
            SecretError::new("secret not found").to_string(),
            "secret not found",
        );
    }
}
