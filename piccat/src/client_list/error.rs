//! A client list error.

use thiserror::Error;
use toml::de;

/// A client list error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ClientListError {
    /// A client ID shared by multiple clients.
    #[error("client ID shared by {0} and {1}")]
    DuplicateClientId(String, String),
    /// No clients.
    #[error("no clients in client list")]
    Empty,
    /// An invalid client ID.
    #[error("invalid ID of client {0}")]
    InvalidClientId(String),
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
    fn display_duplicate_client_id() {
        assert_eq!(
            ClientListError::DuplicateClientId("foo".into(), "bar".into()).to_string(),
            "client ID shared by foo and bar",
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
    fn display_invalid_client_id() {
        assert_eq!(
            ClientListError::InvalidClientId("foo".into()).to_string(),
            "invalid ID of client foo",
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
