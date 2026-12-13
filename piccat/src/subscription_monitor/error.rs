//! A subscription monitor error.

use piccat_core::StoreError;
use thiserror::Error;

/// A subscription monitor error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum SubscriptionMonitorError {
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_store() {
        assert_eq!(
            SubscriptionMonitorError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }
}
