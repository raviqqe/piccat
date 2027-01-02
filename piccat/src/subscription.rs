//! A broker subscription.

mod kind;

pub use self::kind::{SubscriptionKind, SubscriptionKindError};
use crate::ClientId;
use jiff::Timestamp;
use piccat_core::ContractId;

/// A broker subscription.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Subscription {
    client: ClientId,
    contract_id: ContractId,
    kind: SubscriptionKind,
    subscribed_at: Timestamp,
}

impl Subscription {
    /// Creates a subscription.
    pub const fn new(
        client: ClientId,
        contract_id: ContractId,
        kind: SubscriptionKind,
        subscribed_at: Timestamp,
    ) -> Self {
        Self {
            client,
            contract_id,
            kind,
            subscribed_at,
        }
    }

    /// Returns a client ID.
    pub const fn client(&self) -> ClientId {
        self.client
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.contract_id
    }

    /// Returns a kind.
    pub const fn kind(&self) -> SubscriptionKind {
        self.kind
    }

    /// Returns a start time.
    pub const fn subscribed_at(&self) -> Timestamp {
        self.subscribed_at
    }
}
