//! A chat group.

use uuid::Uuid;

/// A chat group.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub struct ChatGroup {
    id: Uuid,
    name: String,
}

impl ChatGroup {
    /// Restores a chat group.
    pub const fn restore(id: Uuid, name: String) -> Self {
        Self { id, name }
    }

    /// Returns an ID.
    pub const fn id(&self) -> Uuid {
        self.id
    }

    /// Returns a name.
    pub fn name(&self) -> &str {
        &self.name
    }
}
