//! A public key error.

use rustls_pki_types::pem;
use thiserror::Error;

/// A public key error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum PublicKeyError {
    /// A PEM error.
    ///
    /// Its message might contain parts of input, such as a key without line breaks.
    #[error("PEM: {0}")]
    Pem(String),
    /// An unsupported public key.
    #[error("unsupported public key")]
    UnsupportedKey,
}

impl From<pem::Error> for PublicKeyError {
    fn from(error: pem::Error) -> Self {
        Self::Pem(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_pem_error() {
        assert_eq!(PublicKeyError::Pem("foo".into()).to_string(), "PEM: foo");
    }

    #[test]
    fn display_unsupported_key() {
        assert_eq!(
            PublicKeyError::UnsupportedKey.to_string(),
            "unsupported public key",
        );
    }
}
