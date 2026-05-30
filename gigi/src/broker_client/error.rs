//! A client error.

use crate::conversion::{DecodeError, EncodeError};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A client error.
#[derive(Debug)]
pub enum ClientError {
    /// An encode error.
    Encode(EncodeError),
    /// A decode error.
    Decode(DecodeError),
    /// A gRPC status error.
    Status(tonic::Status),
}

impl Display for ClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Encode(error) => write!(formatter, "{error}"),
            Self::Decode(error) => write!(formatter, "{error}"),
            Self::Status(status) => write!(formatter, "{status}"),
        }
    }
}

impl Error for ClientError {}

impl From<EncodeError> for ClientError {
    fn from(error: EncodeError) -> Self {
        Self::Encode(error)
    }
}

impl From<DecodeError> for ClientError {
    fn from(error: DecodeError) -> Self {
        Self::Decode(error)
    }
}

impl From<tonic::Status> for ClientError {
    fn from(status: tonic::Status) -> Self {
        Self::Status(status)
    }
}
