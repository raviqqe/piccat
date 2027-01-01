//! An order event kind error.

use thiserror::Error;

/// An order event kind error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum OrderEventKindError {
    /// A parse error.
    #[error("unknown order event kind: {0}")]
    Parse(String),
}
