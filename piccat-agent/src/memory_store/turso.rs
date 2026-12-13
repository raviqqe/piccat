//! A Turso memory store.

use super::MemoryStore;
use crate::{Memory, MemoryKey};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use piccat_core::{
    Timer,
    store::{
        StoreError,
        turso::{format_timestamp, parse_timestamp, text_column},
    },
};
use turso::{
    Database, Row,
    transaction::{Transaction, TransactionBehavior},
};
use uuid::Uuid;

/// A memory store by Turso.
pub struct TursoMemoryStore {
    database: Database,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl TursoMemoryStore {
    /// Creates a store.
    pub fn new(database: Database, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { database, timer }
    }
}

#[async_trait]
impl MemoryStore for TursoMemoryStore {
    async fn create(&self, agent: &str, key: &str, value: &str) -> Result<(), StoreError> {
        let now = format_timestamp(self.timer.now().await);
        let mut connection = self.database.connect()?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        transaction
            .execute(
                "update memories set deleted_at = ?1 \
                 where agent = ?2 and key = ?3 and deleted_at is null",
                (now.clone(), agent.to_owned(), key.to_owned()),
            )
            .await?;

        transaction
            .execute(
                "insert into memories (id, agent, key, value, created_at) \
                 values (?1, ?2, ?3, ?4, ?5)",
                (
                    Uuid::now_v7().to_string(),
                    agent.to_owned(),
                    key.to_owned(),
                    value.to_owned(),
                    now,
                ),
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
        let mut rows = self
            .database
            .connect()?
            .query(
                "select key, value, created_at \
                 from memories \
                 where agent = ?1 and deleted_at is null and created_at >= ?2 \
                 order by created_at desc, id desc \
                 limit ?3",
                (agent.to_owned(), format_timestamp(since), limit as i64),
            )
            .await?;

        let mut memories = vec![];

        while let Some(row) = rows.next().await? {
            memories.push(row.try_into()?);
        }

        Ok(memories)
    }

    async fn keys(&self, agent: &str) -> Result<Vec<MemoryKey>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select key, created_at from memories \
                 where agent = ?1 and deleted_at is null \
                 order by created_at desc, id desc",
                [agent.to_owned()],
            )
            .await?;

        let mut keys = vec![];

        while let Some(row) = rows.next().await? {
            keys.push(row.try_into()?);
        }

        Ok(keys)
    }

    async fn get(&self, agent: &str, key: &str) -> Result<Option<Memory>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select key, value, created_at \
                 from memories \
                 where agent = ?1 and key = ?2 and deleted_at is null",
                (agent.to_owned(), key.to_owned()),
            )
            .await?;

        rows.next().await?.map(Memory::try_from).transpose()
    }

    async fn delete(&self, agent: &str, key: &str) -> Result<(), StoreError> {
        self.database
            .connect()?
            .execute(
                "update memories set deleted_at = ?1 \
                 where agent = ?2 and key = ?3 and deleted_at is null",
                (
                    format_timestamp(self.timer.now().await),
                    agent.to_owned(),
                    key.to_owned(),
                ),
            )
            .await?;

        Ok(())
    }
}

impl TryFrom<Row> for Memory {
    type Error = StoreError;

    fn try_from(row: Row) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            text_column(&row, 0)?,
            text_column(&row, 1)?,
            parse_timestamp(&text_column(&row, 2)?)?,
        ))
    }
}

impl TryFrom<Row> for MemoryKey {
    type Error = StoreError;

    fn try_from(row: Row) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            text_column(&row, 0)?,
            parse_timestamp(&text_column(&row, 1)?)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::memory_store_tests, *};
    use crate::store::turso::create_test_database;
    use piccat_core::ClockTimer;

    memory_store_tests!(
        TursoMemoryStore::new(create_test_database().await, Arc::new(ClockTimer::new())),
        |timer| async move { TursoMemoryStore::new(create_test_database().await, timer) }
    );
}
