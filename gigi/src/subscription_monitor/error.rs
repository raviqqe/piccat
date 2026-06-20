//! A subscription monitor error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use mafty::StoreError;

/// A subscription monitor error.
#[derive(Debug, Eq, PartialEq)]
pub enum SubscriptionMonitorError {
    /// A store error.
    Store(StoreError),
}

impl Error for SubscriptionMonitorError {}

impl Display for SubscriptionMonitorError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Store(error) => write!(formatter, "store: {error}"),
        }
    }
}

impl From<StoreError> for SubscriptionMonitorError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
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
