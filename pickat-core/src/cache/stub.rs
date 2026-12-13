//! A stub cache.

use super::{Cache, CacheError};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::time::Duration;
use tokio::sync::Mutex;

/// A stub cache.
pub struct StubCache {
    entries: Mutex<BTreeMap<String, (String, Option<Duration>)>>,
}

impl StubCache {
    /// Creates a cache.
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// Returns the time-to-live recorded for a key.
    pub async fn ttl(&self, key: &str) -> Option<Option<Duration>> {
        self.entries.lock().await.get(key).map(|(_, ttl)| *ttl)
    }
}

impl Default for StubCache {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Cache for StubCache {
    async fn get(&self, key: &str) -> Result<Option<String>, CacheError> {
        Ok(self
            .entries
            .lock()
            .await
            .get(key)
            .map(|(value, _)| value.clone()))
    }

    async fn set(&self, key: &str, value: &str, ttl: Option<Duration>) -> Result<(), CacheError> {
        self.entries
            .lock()
            .await
            .insert(key.into(), (value.into(), ttl));

        Ok(())
    }

    async fn remove(&self, key: &str) -> Result<(), CacheError> {
        self.entries.lock().await.remove(key);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_missing() {
        assert!(StubCache::new().get("key").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn set_and_get() {
        let cache = StubCache::new();

        cache.set("key", "value", None).await.unwrap();

        assert_eq!(cache.get("key").await.unwrap().unwrap(), "value");
    }

    #[tokio::test]
    async fn remove_entry() {
        let cache = StubCache::new();

        cache.set("key", "value", None).await.unwrap();
        cache.remove("key").await.unwrap();

        assert!(cache.get("key").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn record_missing_ttl() {
        let cache = StubCache::new();

        cache.set("key", "value", None).await.unwrap();

        assert_eq!(cache.ttl("key").await, Some(None));
    }

    #[tokio::test]
    async fn record_ttl() {
        let cache = StubCache::new();

        cache
            .set("key", "value", Some(Duration::from_secs(60)))
            .await
            .unwrap();

        assert_eq!(cache.ttl("key").await, Some(Some(Duration::from_secs(60))));
    }

    #[tokio::test]
    async fn record_missing_key_ttl() {
        assert_eq!(StubCache::new().ttl("key").await, None);
    }
}
