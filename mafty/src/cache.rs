//! A cache.

mod error;
mod memory;
#[cfg(any(test, feature = "test"))]
mod stub;
#[cfg(feature = "valkey")]
mod valkey;

#[cfg(any(test, feature = "test"))]
pub use self::stub::StubCache;
#[cfg(feature = "valkey")]
pub use self::valkey::ValkeyCache;
pub use self::{error::CacheError, memory::MemoryCache};
use async_trait::async_trait;
use core::time::Duration;

/// A key-value cache for low-latency data access.
#[async_trait]
pub trait Cache {
    /// Gets a cached value by key.
    async fn get(&self, key: &str) -> Result<Option<String>, CacheError>;

    /// Sets a value with an optional time-to-live.
    async fn set(&self, key: &str, value: &str, ttl: Option<Duration>) -> Result<(), CacheError>;

    /// Removes a cached value.
    async fn remove(&self, key: &str) -> Result<(), CacheError>;
}
