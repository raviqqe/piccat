//! A chat message.

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

/// A chat message.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct ChatMessage {
    group_id: Uuid,
    sender: String,
    content: String,
    created_at: DateTime<Utc>,
}

impl ChatMessage {
    /// Restores a chat message.
    pub const fn restore(
        group_id: Uuid,
        sender: String,
        content: String,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            group_id,
            sender,
            content,
            created_at,
        }
    }

    /// Returns a chat group ID.
    pub const fn group_id(&self) -> Uuid {
        self.group_id
    }

    /// Returns a sender.
    pub fn sender(&self) -> &str {
        &self.sender
    }

    /// Returns a content.
    pub fn content(&self) -> &str {
        &self.content
    }

    /// Returns a creation time.
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
}
