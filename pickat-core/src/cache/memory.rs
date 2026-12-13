//! An in-memory cache.

use super::CacheError;
use crate::cache::Cache;
use async_trait::async_trait;
use core::time::Duration;
use moka::{Expiry, future::Cache as MokaCache};
use std::time::Instant;

/// An in-memory cache by Moka.
pub struct MemoryCache {
    entries: MokaCache<String, (String, Option<Duration>)>,
}

impl MemoryCache {
    /// Creates a cache.
    pub fn new() -> Self {
        Self {
            entries: MokaCache::builder()
                .max_capacity(10_000)
                .expire_after(EntryExpiry)
                .build(),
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
        Ok(self.entries.get(key).await.map(|(value, _)| value))
    }

    async fn set(&self, key: &str, value: &str, ttl: Option<Duration>) -> Result<(), CacheError> {
        self.entries.insert(key.into(), (value.into(), ttl)).await;
        Ok(())
    }

    async fn remove(&self, key: &str) -> Result<(), CacheError> {
        self.entries.remove(key).await;
        Ok(())
    }
}

struct EntryExpiry;

impl Expiry<String, (String, Option<Duration>)> for EntryExpiry {
    fn expire_after_create(
        &self,
        _key: &String,
        value: &(String, Option<Duration>),
        _created_at: Instant,
    ) -> Option<Duration> {
        value.1
    }

    fn expire_after_update(
        &self,
        _key: &String,
        value: &(String, Option<Duration>),
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        value.1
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

    #[tokio::test]
    async fn keep_entry_within_ttl() {
        let cache = MemoryCache::new();

        cache
            .set("key", "value", Some(Duration::from_secs(60)))
            .await
            .unwrap();

        assert_eq!(cache.get("key").await.unwrap().unwrap(), "value");
    }

    #[tokio::test]
    async fn expire_entry_after_ttl() {
        let cache = MemoryCache::new();

        cache
            .set("key", "value", Some(Duration::from_millis(10)))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(cache.get("key").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn refresh_ttl_on_overwrite() {
        let cache = MemoryCache::new();

        cache
            .set("key", "first", Some(Duration::from_millis(10)))
            .await
            .unwrap();
        cache
            .set("key", "second", Some(Duration::from_secs(60)))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(cache.get("key").await.unwrap().unwrap(), "second");
    }

    #[tokio::test]
    async fn clear_ttl_on_overwrite() {
        let cache = MemoryCache::new();

        cache
            .set("key", "first", Some(Duration::from_millis(10)))
            .await
            .unwrap();
        cache.set("key", "second", None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(cache.get("key").await.unwrap().unwrap(), "second");
    }
}
