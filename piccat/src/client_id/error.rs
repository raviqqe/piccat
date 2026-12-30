//! A client ID error.

use thiserror::Error;

/// A client ID error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ClientIdError {
    /// A parse error.
    #[error("invalid client ID: {0}")]
    Parse(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_parse_error() {
        assert_eq!(
            ClientIdError::Parse("foo".into()).to_string(),
            "invalid client ID: foo",
        );
    }
}
