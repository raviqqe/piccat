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
}

impl Display for BarIntervalError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Parse(value) => write!(formatter, "unknown bar interval: {value}"),
        }
    }
}

impl Error for BarIntervalError {}
