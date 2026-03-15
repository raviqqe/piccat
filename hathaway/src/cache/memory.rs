//! An in-memory cache.

use super::CacheError;
use crate::cache::Cache;
use async_trait::async_trait;
use core::time::Duration;
use moka::future::Cache as MokaCache;

/// An in-memory cache backed by Moka.
pub struct MemoryCache {
    entries: MokaCache<String, String>,
}

impl MemoryCache {
    /// Creates a cache.
    pub fn new() -> Self {
        Self {
            entries: MokaCache::new(10_000),
        }
    }
}

impl Default for MemoryCache {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Cache for MemoryCache {
    async fn get(&self, key: &str) -> Result<Option<String>, CacheError> {
        Ok(self.entries.get(key).await)
    }

    async fn set(&self, key: &str, value: &str, _ttl: Option<Duration>) -> Result<(), CacheError> {
        self.entries.insert(key.into(), value.into()).await;
        Ok(())
    }

    async fn remove(&self, key: &str) -> Result<(), CacheError> {
        self.entries.remove(key).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_missing() {
        assert!(MemoryCache::new().get("key").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn set_and_get() {
        let cache = MemoryCache::new();

        cache.set("key", "value", None).await.unwrap();

        assert_eq!(cache.get("key").await.unwrap().unwrap(), "value");
    }

    #[tokio::test]
    async fn remove_entry() {
        let cache = MemoryCache::new();

        cache.set("key", "value", None).await.unwrap();
        cache.remove("key").await.unwrap();

        assert!(cache.get("key").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn overwrite_entry() {
        let cache = MemoryCache::new();

        cache.set("key", "first", None).await.unwrap();
        cache.set("key", "second", None).await.unwrap();

        assert_eq!(cache.get("key").await.unwrap().unwrap(), "second");
    }
}
