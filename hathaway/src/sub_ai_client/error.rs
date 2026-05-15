//! A sub-AI client error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A sub-AI client error.
#[derive(Debug, Eq, PartialEq)]
pub struct SubAiClientError(String);

impl SubAiClientError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for SubAiClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for SubAiClientError {}
