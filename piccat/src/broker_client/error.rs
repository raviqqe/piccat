//! A client error.

use crate::grpc::{DecodeError, EncodeError};
use piccat_core::SignerError;
use thiserror::Error;

/// A client error.
#[derive(Debug, Error)]
pub enum ClientError {
    /// An encode error.
    #[error(transparent)]
    Encode(#[from] EncodeError),
    /// A decode error.
    #[error(transparent)]
    Decode(#[from] DecodeError),
    /// A missing private key.
    #[error("private key required")]
    MissingKey,
    /// A signer error.
    #[error(transparent)]
    Signer(#[from] SignerError),
    /// A gRPC status error.
    #[error(transparent)]
    Status(#[from] tonic::Status),
    /// TLS configured for a non-HTTPS endpoint.
    #[error("TLS configured with HTTP endpoint")]
    TlsWithoutHttps,
    /// A transport error.
    #[error(transparent)]
    Transport(#[from] tonic::transport::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_missing_key() {
        assert_eq!(ClientError::MissingKey.to_string(), "private key required");
    }

    #[test]
    fn display_tls_without_https() {
        assert_eq!(
            ClientError::TlsWithoutHttps.to_string(),
            "TLS configured with HTTP endpoint"
        );
    }
}
