//! A client token error.

use crate::{PublicKeyError, grpc::DecodeError};
use thiserror::Error;

/// A client token error.
///
/// It never carries contents of tokens.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ClientTokenError {
    /// An expired token.
    #[error("token expired")]
    Expired,
    /// An invalid lifetime of a token.
    #[error("invalid token lifetime")]
    InvalidLifetime,
    /// A malformed token.
    #[error("malformed token")]
    Malformed,
    /// A token not valid yet.
    #[error("token not yet valid")]
    NotYetValid,
    /// A public key error.
    #[error(transparent)]
    PublicKey(#[from] PublicKeyError),
    /// A token for another audience.
    #[error("wrong token audience")]
    WrongAudience,
}

impl From<base64::DecodeError> for ClientTokenError {
    fn from(_: base64::DecodeError) -> Self {
        Self::Malformed
    }
}

impl From<prost::DecodeError> for ClientTokenError {
    fn from(_: prost::DecodeError) -> Self {
        Self::Malformed
    }
}

impl From<DecodeError> for ClientTokenError {
    fn from(_: DecodeError) -> Self {
        Self::Malformed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_expired() {
        assert_eq!(ClientTokenError::Expired.to_string(), "token expired");
    }

    #[test]
    fn display_invalid_lifetime() {
        assert_eq!(
            ClientTokenError::InvalidLifetime.to_string(),
            "invalid token lifetime",
        );
    }

    #[test]
    fn display_malformed() {
        assert_eq!(ClientTokenError::Malformed.to_string(), "malformed token");
    }

    #[test]
    fn display_not_yet_valid() {
        assert_eq!(
            ClientTokenError::NotYetValid.to_string(),
            "token not yet valid",
        );
    }

    #[test]
    fn display_public_key() {
        assert_eq!(
            ClientTokenError::from(PublicKeyError::InvalidSignature).to_string(),
            "invalid signature",
        );
    }

    #[test]
    fn display_wrong_audience() {
        assert_eq!(
            ClientTokenError::WrongAudience.to_string(),
            "wrong token audience",
        );
    }
}
