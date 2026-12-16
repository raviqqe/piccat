//! A time in force error.

use thiserror::Error;

/// A time in force error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum TimeInForceError {
    /// A parse error.
    #[error("unknown time in force: {0}")]
    Parse(String),
}
