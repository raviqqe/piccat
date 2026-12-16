//! A memory key.

use jiff::Timestamp;
use serde::Serialize;

/// A memory key.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct MemoryKey {
    key: String,
    created_at: Timestamp,
}

impl MemoryKey {
    /// Creates a memory key.
    pub const fn new(key: String, created_at: Timestamp) -> Self {
        Self { key, created_at }
    }

    /// Returns a key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns a creation time.
    pub const fn created_at(&self) -> Timestamp {
        self.created_at
    }
}
