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
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use jsonwebtoken::decode_header;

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
            ClientTokenError::from(
                decode_header(format!("{}..", URL_SAFE_NO_PAD.encode(r#"{"alg":"foo"}"#)))
                    .unwrap_err(),
            )
            .to_string(),
            "JSON error: unknown variant `foo`, expected one of `HS256`, `HS384`, `HS512`, \
             `ES256`, `ES384`, `RS256`, `RS384`, `RS512`, `PS256`, `PS384`, `PS512`, `EdDSA` at \
             line 1 column 12",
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
