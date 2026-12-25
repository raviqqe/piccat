//! An option right error.

use thiserror::Error;

/// An option right error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum OptionRightError {
    /// A parse error.
    #[error("unknown option right: {0}")]
    Parse(String),
}
