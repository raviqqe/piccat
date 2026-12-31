//! A client token error.

use jsonwebtoken::errors::ErrorKind;
use piccat_core::PublicKeyError;
use thiserror::Error;

/// A client token error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ClientTokenError {
    /// An expired token.
    #[error("token expired")]
    Expired,
    /// An invalid algorithm of a token.
    #[error("invalid token algorithm")]
    InvalidAlgorithm,
    /// An invalid audience of a token.
    #[error("invalid token audience")]
    InvalidAudience,
    /// An invalid lifetime of a token.
    #[error("invalid token lifetime")]
    InvalidLifetime,
    /// An invalid signature of a token.
    #[error("invalid token signature")]
    InvalidSignature,
    /// An invalid type of a token.
    #[error("invalid token type")]
    InvalidType,
    /// A malformed token.
    #[error("malformed token")]
    Malformed,
    /// A token not valid yet.
    #[error("token not yet valid")]
    NotYetValid,
    /// A public key error.
    #[error(transparent)]
    PublicKey(#[from] PublicKeyError),
}

impl From<base64::DecodeError> for ClientTokenError {
    fn from(_: base64::DecodeError) -> Self {
        Self::Malformed
    }
}

impl From<jsonwebtoken::errors::Error> for ClientTokenError {
    fn from(error: jsonwebtoken::errors::Error) -> Self {
        // The other kinds of errors can quote tokens in their messages.
        match error.kind() {
            ErrorKind::InvalidAlgorithm => Self::InvalidAlgorithm,
            ErrorKind::InvalidAudience => Self::InvalidAudience,
            ErrorKind::InvalidSignature => Self::InvalidSignature,
            _ => Self::Malformed,
        }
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
    fn display_invalid_algorithm() {
        assert_eq!(
            ClientTokenError::InvalidAlgorithm.to_string(),
            "invalid token algorithm",
        );
    }

    #[test]
    fn display_invalid_audience() {
        assert_eq!(
            ClientTokenError::InvalidAudience.to_string(),
            "invalid token audience",
        );
    }

    #[test]
    fn display_invalid_lifetime() {
        assert_eq!(
            ClientTokenError::InvalidLifetime.to_string(),
            "invalid token lifetime",
        );
    }

    #[test]
    fn display_invalid_signature() {
        assert_eq!(
            ClientTokenError::InvalidSignature.to_string(),
            "invalid token signature",
        );
    }

    #[test]
    fn display_invalid_type() {
        assert_eq!(
            ClientTokenError::InvalidType.to_string(),
            "invalid token type",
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
            ClientTokenError::from(PublicKeyError::UnsupportedKey).to_string(),
            "unsupported public key",
        );
    }
}
