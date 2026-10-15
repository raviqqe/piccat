//! A gRPC metric error.

use core::num::ParseIntError;
use http::header::ToStrError;
use thiserror::Error;

/// A gRPC metric error.
#[derive(Debug, Error)]
pub(crate) enum MetricError {
    /// A non-ASCII status code.
    #[error("non-ASCII status code: {0}")]
    NonAscii(#[from] ToStrError),
    /// A non-numeric status code.
    #[error("non-numeric status code: {0}")]
    ParseInt(#[from] ParseIntError),
}
