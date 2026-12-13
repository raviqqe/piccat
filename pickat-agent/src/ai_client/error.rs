//! An AI client error.

use crate::tool::ToolError;
use core::fmt::Display;
use thiserror::Error;

/// An AI client error.
#[derive(Debug, Eq, Error, PartialEq)]
#[error("{0}")]
pub struct AiClientError(String);

impl AiClientError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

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
