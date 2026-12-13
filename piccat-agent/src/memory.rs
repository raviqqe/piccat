//! A memory.

mod key;

pub use self::key::MemoryKey;
use jiff::Timestamp;
use serde::Serialize;

/// A memory.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Memory {
    key: String,
    value: String,
    created_at: Timestamp,
}

impl Memory {
    /// Restores a memory.
    pub const fn restore(key: String, value: String, created_at: Timestamp) -> Self {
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
    pub const fn created_at(&self) -> Timestamp {
        self.created_at
    }
}
