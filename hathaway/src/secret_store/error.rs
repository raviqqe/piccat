//! A secret store error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A secret store error.
#[derive(Debug, Eq, PartialEq)]
pub struct SecretError(String);

impl SecretError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for SecretError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for SecretError {}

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
