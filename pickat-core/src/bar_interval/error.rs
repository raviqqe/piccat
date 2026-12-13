//! A bar interval error.

use thiserror::Error;

/// A bar interval error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum BarIntervalError {
    /// A parse error.
    #[error("unknown bar interval: {0}")]
    Parse(String),
}
