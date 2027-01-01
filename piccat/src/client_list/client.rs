//! A client.

use crate::{AccountId, ClientId};
use piccat_core::PublicKey;

/// A client.
#[derive(Debug, Eq, PartialEq)]
pub struct Client {
    id: ClientId,
    public_key: PublicKey,
    label: String,
    account: AccountId,
}

impl Client {
    /// Creates a client.
    pub fn new(public_key: PublicKey, label: String, account: AccountId) -> Self {
        Self {
            id: (&public_key).into(),
            public_key,
            label,
            account,
        }
    }

    /// Returns an ID.
    pub const fn id(&self) -> ClientId {
        self.id
    }

    /// Returns a public key.
    pub const fn public_key(&self) -> &PublicKey {
        &self.public_key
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{LIVE_ACCOUNT, SAMPLE_CLIENT_ID, sample_public_key};

    #[test]
    fn create() {
        let client = Client::new(sample_public_key(), "foo".into(), LIVE_ACCOUNT);

        assert_eq!(client.id(), SAMPLE_CLIENT_ID.parse().unwrap());
        assert_eq!(client.public_key(), &sample_public_key());
        assert_eq!(client.label(), "foo");
        assert_eq!(client.account(), LIVE_ACCOUNT);
    }
}
