//! A PostgreSQL memory store.

use super::MemoryStore;
use crate::{Memory, MemoryKey};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use piccat_core::{Timer, store::StoreError};
use tracing::debug;
use uuid::Uuid;

/// A memory store by PostgreSQL.
pub struct PostgresMemoryStore {
    pool: Pool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresMemoryStore {
    /// Creates a store.
    pub fn new(pool: Pool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl MemoryStore for PostgresMemoryStore {
    async fn create(&self, agent: &str, key: &str, value: &str) -> Result<(), StoreError> {
        debug!(agent, key, "creating memory");

        let now = self.timer.now().await;
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;

        transaction
            .execute(
                &transaction
                    .prepare_cached(
                        "update memories set deleted_at = $1 \
                         where agent = $2 and key = $3 and deleted_at is null",
                    )
                    .await?,
                &[&now, &agent, &key],
            )
            .await?;

        transaction
            .execute(
                &transaction
                    .prepare_cached(
                        "insert into memories (id, agent, key, value, created_at) \
                         values ($1, $2, $3, $4, $5)",
                    )
                    .await?,
                &[&Uuid::now_v7(), &agent, &key, &value, &now],
            )
            .await?;

        transaction.commit().await?;

        Ok(())
    }

    async fn list(
        &self,
        agent: &str,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<Memory>, StoreError> {
        debug!(agent, limit, "listing memories");

        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select key, value, created_at \
                         from memories \
                         where agent = $1 and deleted_at is null and created_at >= $2 \
                         order by created_at desc, id desc \
                         limit $3",
                    )
                    .await?,
                &[&agent, &since, &i64::try_from(limit)?],
            )
            .await?
            .into_iter()
            .map(|row| {
                Ok(Memory::restore(
                    row.try_get("key")?,
                    row.try_get("value")?,
                    row.try_get("created_at")?,
                ))
            })
            .collect()
    }

    async fn keys(&self, agent: &str) -> Result<Vec<MemoryKey>, StoreError> {
        debug!(agent, "listing memory keys");

        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select key, created_at from memories \
                         where agent = $1 and deleted_at is null \
                         order by created_at desc, id desc",
                    )
                    .await?,
                &[&agent],
            )
            .await?
            .into_iter()
            .map(|row| {
                Ok(MemoryKey::restore(
                    row.try_get("key")?,
                    row.try_get("created_at")?,
                ))
            })
            .collect()
    }

    async fn get(&self, agent: &str, key: &str) -> Result<Option<Memory>, StoreError> {
        debug!(agent, key, "fetching memory");

        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select key, value, created_at \
                         from memories \
                         where agent = $1 and key = $2 and deleted_at is null",
                    )
                    .await?,
                &[&agent, &key],
            )
            .await?
            .map(|row| {
                Ok(Memory::restore(
                    row.try_get("key")?,
                    row.try_get("value")?,
                    row.try_get("created_at")?,
                ))
            })
            .transpose()
    }

    async fn delete(&self, agent: &str, key: &str) -> Result<(), StoreError> {
        debug!(agent, key, "deleting memory");

        let client = self.pool.get().await?;

        client
            .execute(
                &client
                    .prepare_cached(
                        "update memories set deleted_at = $1 \
                         where agent = $2 and key = $3 and deleted_at is null",
                    )
                    .await?,
                &[&self.timer.now().await, &agent, &key],
            )
            .await?;

        Ok(())
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::memory_store_tests, *};
    use crate::postgres_test::create_pool;
    use piccat_core::ClockTimer;

    memory_store_tests!(
        PostgresMemoryStore::new(create_pool().await, Arc::new(ClockTimer::new())),
        |timer| async move { PostgresMemoryStore::new(create_pool().await, timer) }
    );
}
