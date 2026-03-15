//! A Valkey cache.

use super::CacheError;
use crate::cache::Cache;
use async_trait::async_trait;
use core::time::Duration;
use log::debug;
use redis::{AsyncCommands, Client, RedisError, aio::ConnectionManager};

/// A cache backed by a Valkey or Redis-compatible server.
pub struct ValkeyCache {
    connection: ConnectionManager,
}

impl ValkeyCache {
    /// Connects to a Valkey or Redis-compatible server.
    pub async fn new(url: &str) -> Result<Self, CacheError> {
        Ok(Self {
            connection: ConnectionManager::new(Client::open(url)?).await?,
        })
    }
}

#[async_trait]
impl Cache for ValkeyCache {
    async fn get(&self, key: &str) -> Result<Option<String>, CacheError> {
        debug!("cache get: {key}");

        Ok(self.connection.clone().get(key).await?)
    }

    async fn set(&self, key: &str, value: &str, ttl: Option<Duration>) -> Result<(), CacheError> {
        debug!("cache set: {key}");

        let mut connection = self.connection.clone();

        if let Some(ttl) = ttl {
            connection.set_ex(key, value, ttl.as_secs()).await?
        } else {
            connection.set(key, value).await?
        }

        Ok(())
    }

    async fn remove(&self, key: &str) -> Result<(), CacheError> {
        debug!("cache remove: {key}");

        Ok(self.connection.clone().del(key).await?)
    }
}

impl From<RedisError> for CacheError {
    fn from(error: RedisError) -> Self {
        Self::Connection(error.to_string())
    }
}
