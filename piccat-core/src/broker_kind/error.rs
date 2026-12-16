//! A broker kind error.

use thiserror::Error;

/// A broker kind error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum BrokerKindError {
    /// A parse error.
    #[error("unknown broker: {0}")]
    Parse(String),
}
