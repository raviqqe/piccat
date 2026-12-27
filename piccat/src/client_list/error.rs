//! A client list error.

use thiserror::Error;

/// A client list error.
///
/// It never carries account numbers.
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
    /// A parse error at a line.
    #[error("invalid client list at line {0}")]
    Parse(usize),
    /// An account that no gateway manages.
    #[error("account of client {0} not managed by any gateway")]
    UnknownAccount(String),
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(
            ClientListError::Parse(42).to_string(),
            "invalid client list at line 42",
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
