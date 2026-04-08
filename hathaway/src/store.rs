//! A store error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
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

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::new(error)
    }
}

impl From<rust_decimal::Error> for StoreError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::new(error)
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
