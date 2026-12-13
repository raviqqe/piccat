//! A memory key.

use jiff::Timestamp;
use serde::Serialize;

/// A memory key.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct MemoryKey {
    key: String,
    time: Timestamp,
}

impl MemoryKey {
    /// Restores a memory key.
    pub const fn restore(key: String, time: Timestamp) -> Self {
        Self { key, time }
    }

    /// Returns a key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns a creation time.
    pub const fn time(&self) -> Timestamp {
        self.time
    }
}
