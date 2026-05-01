//! A tick type error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A tick type error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TickTypeError {
    /// A parse error.
    Parse,
}

impl Display for TickTypeError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Parse => write!(formatter, "unknown tick type"),
        }
    }
}

impl Error for TickTypeError {}
