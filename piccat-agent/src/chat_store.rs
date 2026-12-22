//! A chat store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresChatStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoChatStore;
use crate::ChatMessage;
use async_trait::async_trait;
use jiff::Timestamp;
use piccat_core::store::StoreError;
use uuid::Uuid;

/// A chat store.
#[async_trait]
pub trait ChatStore {
    /// Creates a chat group.
    async fn create_group(&self, name: &str) -> Result<Uuid, StoreError>;

    /// Finds a chat group.
    async fn find_group(&self, name: &str) -> Result<Option<Uuid>, StoreError>;

    /// Sends a chat message.
    async fn send_message(
        &self,
        group_id: Uuid,
        sender: &str,
        content: &str,
    ) -> Result<ChatMessage, StoreError>;

    /// Lists chat messages.
    async fn messages(&self, group_id: Uuid, limit: usize) -> Result<Vec<ChatMessage>, StoreError>;

    /// Lists chat messages created at or after a given time.
    async fn messages_since(
        &self,
        group_id: Uuid,
        since: Timestamp,
        limit: usize,
    ) -> Result<Vec<ChatMessage>, StoreError>;
}
