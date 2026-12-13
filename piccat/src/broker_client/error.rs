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
}
