//! A market subscription kind error.

use thiserror::Error;

/// A market subscription kind error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum SubscriptionKindError {
    /// A parse error.
    #[error("unknown subscription kind: {0}")]
    Parse(String),
}
