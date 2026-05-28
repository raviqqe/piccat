//! A bar builder error.

use crate::bar_interval::BarIntervalError;
use chrono::{DateTime, Utc};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A bar builder error.
#[derive(Debug, Eq, PartialEq)]
pub enum BarBuilderError {
    /// A bar interval error.
    Interval(BarIntervalError),
    /// An out-of-order trade.
    OutOfOrder(DateTime<Utc>),
}

impl Display for BarBuilderError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Interval(error) => write!(formatter, "{error}"),
            Self::OutOfOrder(time) => write!(formatter, "out-of-order trade at {time}"),
        }
    }
}

impl Error for BarBuilderError {}

impl From<BarIntervalError> for BarBuilderError {
    fn from(error: BarIntervalError) -> Self {
        Self::Interval(error)
    }
}
