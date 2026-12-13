//! A client error.

use crate::conversion::{DecodeError, EncodeError};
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
    /// A gRPC status error.
    #[error(transparent)]
    Status(#[from] tonic::Status),
    /// TLS configured with an endpoint not of HTTPS.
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
    fn display_tls_without_https() {
        assert_eq!(
            ClientError::TlsWithoutHttps.to_string(),
            "TLS configured with HTTP endpoint"
        );
    }
}
