//! A secret store error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use std::env::VarError;

/// A secret store error.
#[derive(Debug, Eq, PartialEq)]
pub enum SecretError {
    /// A secret not found.
    NotFound(String),
    /// An other failure.
    Other(String),
}

impl Error for SecretError {}

impl Display for SecretError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::NotFound(message) => write!(formatter, "secret not found: {message}"),
            Self::Other(message) => write!(formatter, "connection: {message}"),
        }
    }
}

impl From<VarError> for SecretError {
    fn from(error: VarError) -> Self {
        Self::NotFound(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_not_found() {
        assert_eq!(
            SecretError::NotFound("api_key".into()).to_string(),
            "secret not found: api_key",
        );
    }
}
