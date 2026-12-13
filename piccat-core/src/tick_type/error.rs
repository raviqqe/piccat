//! A tick type error.

use thiserror::Error;

/// A tick type error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum TickTypeError {
    /// A parse error.
    #[error("unknown tick type")]
    Parse,
}
