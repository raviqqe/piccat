//! An authentication error.

use crate::{ClientId, PublicKeyError, grpc::DecodeError};
use thiserror::Error;

/// An authentication error.
///
/// It never carries contents of tokens except IDs of clients with valid signatures.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum AuthenticationError {
    /// An invalid lifetime of a token.
    #[error("invalid token lifetime")]
    InvalidLifetime,
    /// A malformed token.
    #[error("malformed token")]
    MalformedToken,
    /// A missing token.
    #[error("missing token")]
    MissingToken,
    /// A public key error.
    #[error(transparent)]
    PublicKey(#[from] PublicKeyError),
    /// An expired token.
    #[error("token expired")]
    TokenExpired,
    /// A token not valid yet.
    #[error("token not yet valid")]
    TokenNotYetValid,
    /// A token exceeding the maximum length.
    #[error("token too long")]
    TokenTooLong,
    /// An unknown client.
    #[error("unknown client: {0}")]
    UnknownClient(ClientId),
    /// A token for another audience.
    #[error("wrong token audience")]
    WrongAudience,
}

impl From<base64::DecodeError> for AuthenticationError {
    fn from(_: base64::DecodeError) -> Self {
        Self::MalformedToken
    }
}

impl From<prost::DecodeError> for AuthenticationError {
    fn from(_: prost::DecodeError) -> Self {
        Self::MalformedToken
    }
}

impl From<DecodeError> for AuthenticationError {
    fn from(_: DecodeError) -> Self {
        Self::MalformedToken
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        for (error, message) in [
            (
                AuthenticationError::InvalidLifetime,
                "invalid token lifetime",
            ),
            (AuthenticationError::MalformedToken, "malformed token"),
            (AuthenticationError::MissingToken, "missing token"),
            (PublicKeyError::InvalidSignature.into(), "invalid signature"),
            (AuthenticationError::TokenExpired, "token expired"),
            (AuthenticationError::TokenNotYetValid, "token not yet valid"),
            (AuthenticationError::TokenTooLong, "token too long"),
            (
                AuthenticationError::UnknownClient(ClientId::new([0; 32])),
                "unknown client: ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            ),
            (AuthenticationError::WrongAudience, "wrong token audience"),
        ] {
            assert_eq!(error.to_string(), message);
        }
    }
}
