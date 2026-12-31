//! A client token error.

use piccat_core::PublicKeyError;
use thiserror::Error;

/// A client token error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum ClientTokenError {
    /// An expired token.
    #[error("token expired")]
    Expired,
    /// An invalid lifetime of a token.
    #[error("invalid token lifetime")]
    InvalidLifetime,
    /// An invalid type of a token.
    #[error("invalid token type")]
    InvalidType,
    /// A JWT error.
    #[error(transparent)]
    Jwt(#[from] jsonwebtoken::errors::Error),
    /// A token not valid yet.
    #[error("token not yet valid")]
    NotYetValid,
    /// A public key error.
    #[error(transparent)]
    PublicKey(#[from] PublicKeyError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::errors::ErrorKind;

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
    fn display_invalid_type() {
        assert_eq!(
            ClientTokenError::InvalidType.to_string(),
            "invalid token type",
        );
    }

    #[test]
    fn display_jwt() {
        assert_eq!(
            ClientTokenError::Jwt(ErrorKind::MissingRequiredClaim("exp".into()).into()).to_string(),
            "Missing required claim: exp",
        );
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
