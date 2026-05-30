//! A gRPC metric error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    num::ParseIntError,
};
use http::header::ToStrError;

/// A gRPC metric error.
#[derive(Debug)]
pub(crate) enum MetricError {
    /// A missing method.
    MissingMethod,
    /// A missing service.
    MissingService,
    /// A non-ASCII status code.
    NonAscii(ToStrError),
    /// A non-numeric status code.
    ParseInt(ParseIntError),
}

impl Display for MetricError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::MissingMethod => formatter.write_str("missing gRPC method"),
            Self::MissingService => formatter.write_str("missing gRPC service"),
            Self::NonAscii(error) => write!(formatter, "non-ASCII status code: {error}"),
            Self::ParseInt(error) => write!(formatter, "non-numeric status code: {error}"),
        }
    }
}

impl Error for MetricError {}

impl From<ToStrError> for MetricError {
    fn from(error: ToStrError) -> Self {
        Self::NonAscii(error)
    }
}

impl From<ParseIntError> for MetricError {
    fn from(error: ParseIntError) -> Self {
        Self::ParseInt(error)
    }
}
