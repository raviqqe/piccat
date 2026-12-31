//! A client list error.

use thiserror::Error;
use toml::de;

/// A client list error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ClientListError {
    /// A public key shared by multiple clients.
    #[error("public key shared by {0} and {1}")]
    DuplicatePublicKey(String, String),
    /// No clients.
    #[error("no clients in client list")]
    Empty,
    /// An invalid public key.
    #[error("invalid public key of client {0}")]
    InvalidPublicKey(String),
    /// A parse error.
    #[error(transparent)]
    Parse(de::Error),
    /// An account that no gateway manages.
    #[error("account of client {0} not managed by any gateway")]
    UnknownAccount(String),
}

impl From<de::Error> for ClientListError {
    fn from(mut error: de::Error) -> Self {
        error.set_input(None);

        Self::Parse(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::de::Error;

    #[test]
    fn display_duplicate_public_key() {
        assert_eq!(
            ClientListError::DuplicatePublicKey("foo".into(), "bar".into()).to_string(),
            "public key shared by foo and bar",
        );
    }

    #[test]
    fn display_empty_list() {
        assert_eq!(
            ClientListError::Empty.to_string(),
            "no clients in client list",
        );
    }

    #[test]
    fn display_invalid_public_key() {
        assert_eq!(
            ClientListError::InvalidPublicKey("foo".into()).to_string(),
            "invalid public key of client foo",
        );
    }

    #[test]
    fn display_parse_error() {
        let error = de::Error::custom("foo");

        assert_eq!(
            ClientListError::from(error.clone()).to_string(),
            error.to_string(),
        );
    }

    #[test]
    fn display_unknown_account() {
        assert_eq!(
            ClientListError::UnknownAccount("foo".into()).to_string(),
            "account of client foo not managed by any gateway",
        );
    }
}
