//! A PostgreSQL chat store.

use super::ChatStore;
use crate::{ChatGroup, ChatMessage};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{Timer, store::StoreError};
use sqlx::{PgPool, Row};
use tracing::debug;
use uuid::Uuid;

/// A chat store by PostgreSQL.
pub struct PostgresChatStore {
    pool: PgPool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresChatStore {
    /// Creates a store.
    pub fn new(pool: PgPool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl ChatStore for PostgresChatStore {
    async fn create_group(&self, name: &str) -> Result<Uuid, StoreError> {
        debug!(name, "creating chat group");

        let id = Uuid::now_v7();

        sqlx::query("insert into chat_groups (id, name, created_at) values ($1, $2, $3)")
            .bind(id)
            .bind(name)
            .bind(self.timer.now().await)
            .execute(&self.pool)
            .await?;

        Ok(id)
    }

    async fn find_group(&self, name: &str) -> Result<Option<Uuid>, StoreError> {
        debug!(name, "finding chat group");

        sqlx::query("select id from chat_groups where name = $1")
            .bind(name)
            .fetch_optional(&self.pool)
            .await?
            .map(|row| Ok(row.try_get("id")?))
            .transpose()
    }

    async fn groups(&self) -> Result<Vec<ChatGroup>, StoreError> {
        debug!("listing chat groups");

        sqlx::query("select id, name from chat_groups order by name asc")
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(|row| Ok(ChatGroup::restore(row.try_get("id")?, row.try_get("name")?)))
            .collect()
    }

    async fn send_message(
        &self,
        group_id: Uuid,
        sender: &str,
        content: &str,
    ) -> Result<ChatMessage, StoreError> {
        debug!(%group_id, sender, "sending chat message");

        let created_at = self.timer.now().await;

        if sqlx::query(
            "insert into chat_messages \
             (id, group_id, sender, content, created_at) \
             select $1, $2, $3, $4, $5 \
             where exists (select 1 from chat_groups where id = $2)",
        )
        .bind(Uuid::now_v7())
        .bind(group_id)
        .bind(sender)
        .bind(content)
        .bind(created_at)
        .execute(&self.pool)
        .await?
        .rows_affected()
            == 0
        {
            return Err(StoreError::new(format!("chat group {group_id} not found")));
        }

        Ok(ChatMessage::restore(
            group_id,
            sender.to_owned(),
            content.to_owned(),
            created_at,
        ))
    }

    async fn messages(&self, group_id: Uuid, limit: usize) -> Result<Vec<ChatMessage>, StoreError> {
        debug!(%group_id, limit, "listing chat messages");

        sqlx::query(
            "select group_id, sender, content, created_at from ( \
                 select id, group_id, sender, content, created_at \
                 from chat_messages \
                 where group_id = $1 \
                 order by created_at desc, id desc \
                 limit $2 \
             ) recent order by created_at asc, id asc",
        )
        .bind(group_id)
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| {
            Ok(ChatMessage::restore(
                row.try_get("group_id")?,
                row.try_get("sender")?,
                row.try_get("content")?,
                row.try_get("created_at")?,
            ))
        })
        .collect()
    }

    async fn messages_since(
        &self,
        group_id: Uuid,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ChatMessage>, StoreError> {
        debug!(%group_id, %since, limit, "listing chat messages since time");

        sqlx::query(
            "select group_id, sender, content, created_at from ( \
                 select id, group_id, sender, content, created_at \
                 from chat_messages \
                 where group_id = $1 and created_at >= $2 \
                 order by created_at desc, id desc \
                 limit $3 \
             ) recent order by created_at asc, id asc",
        )
        .bind(group_id)
        .bind(since)
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| {
            Ok(ChatMessage::restore(
                row.try_get("group_id")?,
                row.try_get("sender")?,
                row.try_get("content")?,
                row.try_get("created_at")?,
            ))
        })
        .collect()
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::chat_store_tests, *};
    use crate::postgres_test::create_pool;
    use mafty::ClockTimer;

    chat_store_tests!(PostgresChatStore::new(
        create_pool().await,
        Arc::new(ClockTimer::new()),
    ));
}
