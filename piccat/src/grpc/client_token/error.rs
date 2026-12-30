//! A client token error.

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
    /// An unsupported extension of a token.
    #[error("unsupported token extension")]
    UnsupportedExtension,
}

impl From<base64::DecodeError> for ClientTokenError {
    fn from(_: base64::DecodeError) -> Self {
        Self::Malformed
    }
}

impl From<jiff::Error> for ClientTokenError {
    fn from(_: jiff::Error) -> Self {
        Self::Malformed
    }
}

impl From<serde_json::Error> for ClientTokenError {
    fn from(_: serde_json::Error) -> Self {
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
            ClientTokenError::from(PublicKeyError::InvalidSignature).to_string(),
            "invalid signature",
        );
    }

    #[test]
    fn display_unsupported_extension() {
        assert_eq!(
            ClientTokenError::UnsupportedExtension.to_string(),
            "unsupported token extension",
        );
    }
}
