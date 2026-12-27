//! A signer error.

use crate::PublicKeyError;
use core::fmt::Display;
use thiserror::Error;

/// A signer error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum SignerError {
    /// An invalid private key.
    ///
    /// It never carries any details because parse errors might contain parts of private keys.
    #[error("invalid private key")]
    InvalidPrivateKey,
    /// A key management service error.
    #[error("key management service: {0}")]
    Kms(String),
    /// A missing private key.
    #[error("private key required")]
    MissingKey,
    /// A public key error.
    #[error(transparent)]
    PublicKey(#[from] PublicKeyError),
    /// A failure to read a private key.
    #[error("failed to read private key: {0}")]
    Read(String),
    /// A signing failure.
    #[error("signing failed")]
    Sign,
}

impl SignerError {
    pub(super) fn read(error: impl Display) -> Self {
        Self::Read(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_invalid_private_key() {
        assert_eq!(
            SignerError::InvalidPrivateKey.to_string(),
            "invalid private key",
        );
    }

    #[test]
    fn display_kms_error() {
        assert_eq!(
            SignerError::Kms("foo".into()).to_string(),
            "key management service: foo",
        );
    }

    #[test]
    fn display_missing_key() {
        assert_eq!(SignerError::MissingKey.to_string(), "private key required");
    }

    #[test]
    fn display_read_error() {
        assert_eq!(
            SignerError::read("foo").to_string(),
            "failed to read private key: foo",
        );
    }

    #[test]
    fn display_signing_failure() {
        assert_eq!(SignerError::Sign.to_string(), "signing failed");
    }
}
