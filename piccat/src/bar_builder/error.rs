//! A bar builder error.

use chrono::{DateTime, OutOfRangeError, RoundingError, Utc};
use thiserror::Error;

/// A bar builder error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum BarBuilderError {
    /// An out-of-range interval.
    #[error("interval {0}")]
    Interval(#[from] OutOfRangeError),
    /// An out-of-order trade.
    #[error("out-of-order trade at {0}")]
    OutOfOrder(DateTime<Utc>),
    /// A rounding error.
    #[error(transparent)]
    Rounding(#[from] RoundingError),
}
