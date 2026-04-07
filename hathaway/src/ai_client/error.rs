//! An AI client error.

use crate::tool::ToolError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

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

impl From<ToolError> for AiClientError {
    fn from(error: ToolError) -> Self {
        Self::new(error)
    }
}

impl From<serde_json::Error> for AiClientError {
    fn from(error: serde_json::Error) -> Self {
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
