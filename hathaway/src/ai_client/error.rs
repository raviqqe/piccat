//! An AI client error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use serde_json::Error as JsonError;

/// An AI client error.
#[derive(Debug, Eq, PartialEq)]
pub enum AiError {
    /// An other error.
    Other(String),
    /// A parse failure.
    Parse(String),
}

impl Error for AiError {}

impl Display for AiError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Other(message) => write!(formatter, "{message}"),
            Self::Parse(message) => write!(formatter, "parse: {message}"),
        }
    }
}

impl From<JsonError> for AiError {
    fn from(error: JsonError) -> Self {
        Self::Parse(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_other() {
        assert_eq!(AiError::Other("timeout".into()).to_string(), "timeout");
    }

    #[test]
    fn display_parse() {
        let error: AiError = serde_json::from_str::<String>("not json")
            .unwrap_err()
            .into();

        assert!(error.to_string().starts_with("parse:"));
    }
}
