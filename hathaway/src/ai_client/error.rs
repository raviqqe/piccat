//! An AI client error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use serde_json::Error as JsonError;

/// An AI client error.
#[derive(Debug, Eq, PartialEq)]
pub struct AiClientError(String);

impl AiClientError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for AiClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for AiClientError {}

impl From<JsonError> for AiClientError {
    fn from(error: JsonError) -> Self {
        Self::new(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(AiClientError::new("timeout").to_string(), "timeout");
    }
}
