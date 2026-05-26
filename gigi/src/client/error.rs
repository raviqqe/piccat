//! A client error.

use crate::conversion::ConversionError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A client error.
#[derive(Debug)]
pub enum ClientError {
    /// A response conversion error.
    Conversion(ConversionError),
    /// A gRPC status error.
    Status(tonic::Status),
}

impl Display for ClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Conversion(error) => write!(formatter, "{error}"),
            Self::Status(status) => write!(formatter, "{status}"),
        }
    }
}

impl Error for ClientError {}

impl From<ConversionError> for ClientError {
    fn from(error: ConversionError) -> Self {
        Self::Conversion(error)
    }
}

impl From<tonic::Status> for ClientError {
    fn from(status: tonic::Status) -> Self {
        Self::Status(status)
    }
}
