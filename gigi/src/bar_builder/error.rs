//! A bar builder error.

use chrono::{DateTime, OutOfRangeError, RoundingError, Utc};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A bar builder error.
#[derive(Debug, Eq, PartialEq)]
pub enum BarBuilderError {
    /// An out-of-range interval.
    Interval(OutOfRangeError),
    /// An out-of-order trade.
    OutOfOrder(DateTime<Utc>),
    /// A rounding error.
    Rounding(RoundingError),
}

impl Display for BarBuilderError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Interval(error) => write!(formatter, "interval {error}"),
            Self::OutOfOrder(time) => write!(formatter, "out-of-order trade at {time}"),
            Self::Rounding(error) => write!(formatter, "{error}"),
        }
    }
}

impl Error for BarBuilderError {}

impl From<OutOfRangeError> for BarBuilderError {
    fn from(error: OutOfRangeError) -> Self {
        Self::Interval(error)
    }
}

impl From<RoundingError> for BarBuilderError {
    fn from(error: RoundingError) -> Self {
        Self::Rounding(error)
    }
}
