//! A memory.

mod key;

pub use self::key::MemoryKey;
use chrono::{DateTime, Utc};
use serde::Serialize;

/// A memory.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Memory {
    key: String,
    value: String,
    created_at: DateTime<Utc>,
}

impl Memory {
    /// Restores a memory.
    pub const fn restore(key: String, value: String, created_at: DateTime<Utc>) -> Self {
        Self {
            key,
            value,
            created_at,
        }
    }

    /// Returns a key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns a value.
    pub fn value(&self) -> &str {
        &self.value
    }

    /// Returns a creation time.
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
}
