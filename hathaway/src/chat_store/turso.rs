//! A Turso chat store.

use super::ChatStore;
use crate::{ChatGroup, ChatMessage};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{
    Timer,
    store::{
        StoreError,
        turso::{format_timestamp, parse_timestamp, text_column},
    },
};
use turso::{Database, Row};
use uuid::Uuid;

/// A chat store by Turso.
pub struct TursoChatStore {
    database: Database,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl TursoChatStore {
    /// Creates a store.
    pub fn new(database: Database, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { database, timer }
    }
}

#[async_trait]
impl ChatStore for TursoChatStore {
    async fn create_group(&self, name: &str) -> Result<Uuid, StoreError> {
        let id = Uuid::now_v7();

        self.database
            .connect()?
            .execute(
                "insert into chat_groups (id, name, created_at) values (?1, ?2, ?3)",
                (
                    id.to_string(),
                    name.to_owned(),
                    format_timestamp(self.timer.now().await),
                ),
            )
            .await?;

        Ok(id)
    }

    async fn find_group(&self, name: &str) -> Result<Option<Uuid>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select id from chat_groups where name = ?1",
                [name.to_owned()],
            )
            .await?;

        rows.next()
            .await?
            .map(|row| parse_uuid(&text_column(&row, 0)?))
            .transpose()
    }

    async fn groups(&self) -> Result<Vec<ChatGroup>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query("select id, name from chat_groups order by name asc", ())
            .await?;

        let mut groups = vec![];

        while let Some(row) = rows.next().await? {
            groups.push(row.try_into()?);
        }

        Ok(groups)
    }

    async fn send_message(
        &self,
        group_id: Uuid,
        sender: &str,
        content: &str,
    ) -> Result<ChatMessage, StoreError> {
        let created_at = self.timer.now().await;

        if self
            .database
            .connect()?
            .execute(
                "insert into chat_messages \
                 (id, group_id, sender, content, created_at) \
                 select ?1, ?2, ?3, ?4, ?5 \
                 where exists (select 1 from chat_groups where id = ?2)",
                (
                    Uuid::now_v7().to_string(),
                    group_id.to_string(),
                    sender.to_owned(),
                    content.to_owned(),
                    format_timestamp(created_at),
                ),
            )
            .await?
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
        let mut rows = self
            .database
            .connect()?
            .query(
                "select group_id, sender, content, created_at from ( \
                     select id, group_id, sender, content, created_at \
                     from chat_messages \
                     where group_id = ?1 \
                     order by created_at desc, id desc \
                     limit ?2 \
                 ) order by created_at asc, id asc",
                (group_id.to_string(), i64::try_from(limit)?),
            )
            .await?;

        let mut messages = vec![];

        while let Some(row) = rows.next().await? {
            messages.push(row.try_into()?);
        }

        Ok(messages)
    }

    async fn messages_since(
        &self,
        group_id: Uuid,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ChatMessage>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select group_id, sender, content, created_at from ( \
                     select id, group_id, sender, content, created_at \
                     from chat_messages \
                     where group_id = ?1 and created_at >= ?2 \
                     order by created_at desc, id desc \
                     limit ?3 \
                 ) order by created_at asc, id asc",
                (
                    group_id.to_string(),
                    format_timestamp(since),
                    i64::try_from(limit)?,
                ),
            )
            .await?;

        let mut messages = vec![];

        while let Some(row) = rows.next().await? {
            messages.push(row.try_into()?);
        }

        Ok(messages)
    }
}

impl TryFrom<Row> for ChatGroup {
    type Error = StoreError;

    fn try_from(row: Row) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            parse_uuid(&text_column(&row, 0)?)?,
            text_column(&row, 1)?,
        ))
    }
}

impl TryFrom<Row> for ChatMessage {
    type Error = StoreError;

    fn try_from(row: Row) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            parse_uuid(&text_column(&row, 0)?)?,
            text_column(&row, 1)?,
            text_column(&row, 2)?,
            parse_timestamp(&text_column(&row, 3)?)?,
        ))
    }
}

fn parse_uuid(value: &str) -> Result<Uuid, StoreError> {
    Uuid::parse_str(value).map_err(|error| StoreError::new(format!("invalid uuid: {error}")))
}

#[cfg(test)]
mod tests {
    use super::{super::test::chat_store_tests, *};
    use crate::store::turso::create_test_database;
    use mafty::ClockTimer;

    chat_store_tests!(TursoChatStore::new(
        create_test_database().await,
        Arc::new(ClockTimer::new()),
    ));
}
