//! A bar interval error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A bar interval error.
#[derive(Debug, Eq, PartialEq)]
pub enum BarIntervalError {
    /// A parse error.
    Parse(String),
    /// An out-of-range timestamp.
    OutOfRange(i64),
}

impl Display for BarIntervalError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Parse(value) => write!(formatter, "unknown bar interval: {value}"),
            Self::OutOfRange(seconds) => write!(formatter, "timestamp out of range: {seconds}"),
        }
    }
}

impl Error for BarIntervalError {}
