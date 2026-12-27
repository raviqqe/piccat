//! A registered client.

use crate::ClientId;
use piccat_core::AccountId;

/// A registered client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Client {
    id: ClientId,
    label: String,
    account: AccountId,
}

impl Client {
    /// Creates a client.
    pub const fn new(id: ClientId, label: String, account: AccountId) -> Self {
        Self { id, label, account }
    }

    /// Returns an ID.
    pub const fn id(&self) -> ClientId {
        self.id
    }

    /// Returns a label.
    pub const fn label(&self) -> &str {
        self.label.as_str()
    }

    /// Returns an account.
    pub const fn account(&self) -> AccountId {
        self.account
    }
}
