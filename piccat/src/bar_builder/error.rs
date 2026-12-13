//! A bar builder error.

use core::time::Duration;
use jiff::Timestamp;
use thiserror::Error;

/// A bar builder error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum BarBuilderError {
    /// An out-of-range interval.
    #[error("interval {0:?} out of range")]
    Interval(Duration),
    /// An out-of-order trade.
    #[error("out-of-order trade at {}", .0.strftime("%F %T%.f %Z"))]
    OutOfOrder(Timestamp),
    /// A rounding error.
    #[error("{0}")]
    Rounding(String),
}
