//! An authentication error.

use crate::{ClientId, grpc::client_token::ClientTokenError};
use thiserror::Error;

/// An authentication error.
///
/// It never carries contents of tokens except IDs of clients with valid signatures.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum AuthenticationError {
    /// A client token error.
    #[error(transparent)]
    ClientToken(#[from] ClientTokenError),
    /// Malformed authorization metadata.
    #[error("malformed authorization metadata")]
    MalformedMetadata,
    /// A missing token.
    #[error("missing token")]
    MissingToken,
    /// A token exceeding the maximum length.
    #[error("token too long")]
    TokenTooLong,
    /// An unknown client.
    #[error("unknown client: {0}")]
    UnknownClient(ClientId),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::ED25519_CLIENT_ID;

    #[test]
    fn display_client_token() {
        assert_eq!(
            AuthenticationError::from(ClientTokenError::Expired).to_string(),
            "token expired",
        );
    }

    #[test]
    fn display_malformed_metadata() {
        assert_eq!(
            AuthenticationError::MalformedMetadata.to_string(),
            "malformed authorization metadata",
        );
    }

    #[test]
    fn display_missing_token() {
        assert_eq!(
            AuthenticationError::MissingToken.to_string(),
            "missing token",
        );
    }

    #[test]
    fn display_token_too_long() {
        assert_eq!(
            AuthenticationError::TokenTooLong.to_string(),
            "token too long",
        );
    }

    #[test]
    fn display_unknown_client() {
        assert_eq!(
            AuthenticationError::UnknownClient(ED25519_CLIENT_ID.parse().unwrap()).to_string(),
            format!("unknown client: {ED25519_CLIENT_ID}"),
        );
    }
}
