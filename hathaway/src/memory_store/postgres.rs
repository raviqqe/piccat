//! A PostgreSQL memory store.

use super::MemoryStore;
use crate::{Memory, store::StoreError, timer::Timer};
use alloc::sync::Arc;
use async_trait::async_trait;
use sqlx::{PgPool, Row};
use tracing::debug;
use uuid::Uuid;

/// A memory store by PostgreSQL.
pub struct PostgresMemoryStore {
    pool: PgPool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresMemoryStore {
    /// Creates a store.
    pub fn new(pool: PgPool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl MemoryStore for PostgresMemoryStore {
    async fn create(&self, key: &str, value: &str) -> Result<(), StoreError> {
        debug!(key, "creating memory");

        let now = self.timer.now().await;
        let mut transaction = self.pool.begin().await?;

        sqlx::query(
            "update memories set deleted_at = $1 \
             where key = $2 and deleted_at is null",
        )
        .bind(now)
        .bind(key)
        .execute(&mut *transaction)
        .await?;

        sqlx::query(
            "insert into memories (id, key, value, created_at) \
             values ($1, $2, $3, $4)",
        )
        .bind(Uuid::now_v7())
        .bind(key)
        .bind(value)
        .bind(now)
        .execute(&mut *transaction)
        .await?;

        transaction.commit().await?;

        Ok(())
    }

    async fn list(&self, limit: usize) -> Result<Vec<Memory>, StoreError> {
        debug!(limit, "listing memories");

        sqlx::query(
            "select key, value, created_at \
             from memories \
             where deleted_at is null \
             order by created_at desc, id desc \
             limit $1",
        )
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.pool)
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

    async fn keys(&self) -> Result<Vec<String>, StoreError> {
        debug!("listing memory keys");

        sqlx::query(
            "select key from memories \
             where deleted_at is null \
             order by created_at desc, id desc",
        )
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| Ok(row.try_get("key")?))
        .collect()
    }

    async fn get(&self, key: &str) -> Result<Option<Memory>, StoreError> {
        debug!(key, "fetching memory");

        sqlx::query(
            "select key, value, created_at \
             from memories \
             where key = $1 and deleted_at is null",
        )
        .bind(key)
        .fetch_optional(&self.pool)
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

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        debug!(key, "deleting memory");

        sqlx::query(
            "update memories set deleted_at = $1 \
             where key = $2 and deleted_at is null",
        )
        .bind(self.timer.now().await)
        .bind(key)
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::memory_store_tests, *};
    use crate::{ClockTimer, postgres_test::create_pool};

    memory_store_tests!(PostgresMemoryStore::new(
        create_pool().await,
        Arc::new(ClockTimer::new()),
    ));
}
