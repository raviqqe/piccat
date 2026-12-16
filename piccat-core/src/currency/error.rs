//! A currency error.

use thiserror::Error;

/// A currency error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum CurrencyError {
    /// A parse error.
    #[error("unknown currency: {0}")]
    Parse(String),
}
