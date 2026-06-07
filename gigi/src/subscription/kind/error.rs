//! A market subscription kind error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A market subscription kind error.
#[derive(Debug, Eq, PartialEq)]
pub enum SubscriptionKindError {
    /// A parse error.
    Parse(String),
}

impl Display for SubscriptionKindError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Parse(value) => write!(formatter, "unknown subscription kind: {value}"),
        }
    }
}

impl Error for SubscriptionKindError {}
