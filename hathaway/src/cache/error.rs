//! A cache error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A cache error.
#[derive(Debug, Eq, PartialEq)]
pub struct CacheError(String);

impl CacheError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for CacheError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for CacheError {}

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
