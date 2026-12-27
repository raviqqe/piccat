//! A public key error.

use thiserror::Error;

/// A public key error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum PublicKeyError {
    /// An invalid signature.
    #[error("invalid signature")]
    InvalidSignature,
    /// An unsupported public key.
    #[error("unsupported public key")]
    UnsupportedKey,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_invalid_signature() {
        assert_eq!(
            PublicKeyError::InvalidSignature.to_string(),
            "invalid signature",
        );
    }

    #[test]
    fn display_unsupported_key() {
        assert_eq!(
            PublicKeyError::UnsupportedKey.to_string(),
            "unsupported public key",
        );
    }
}
