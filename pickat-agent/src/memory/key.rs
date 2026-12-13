//! A memory key.

use chrono::{DateTime, Utc};
use serde::Serialize;

/// A memory key.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct MemoryKey {
    key: String,
    time: DateTime<Utc>,
}

impl MemoryKey {
    /// Restores a memory key.
    pub const fn restore(key: String, time: DateTime<Utc>) -> Self {
        Self { key, time }
    }

    /// Returns a key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns a creation time.
    pub const fn time(&self) -> DateTime<Utc> {
        self.time
    }
}
