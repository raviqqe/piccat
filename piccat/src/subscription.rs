//! A broker subscription.

mod kind;

pub use self::kind::{SubscriptionKind, SubscriptionKindError};
use chrono::{DateTime, Utc};
use piccat_core::ContractId;

/// A broker subscription.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Subscription {
    contract_id: ContractId,
    kind: SubscriptionKind,
    subscribed_at: DateTime<Utc>,
}

impl Subscription {
    /// Creates a subscription.
    pub const fn new(
        contract_id: ContractId,
        kind: SubscriptionKind,
        subscribed_at: DateTime<Utc>,
    ) -> Self {
        Self {
            contract_id,
            kind,
            subscribed_at,
        }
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
    pub const fn subscribed_at(&self) -> DateTime<Utc> {
        self.subscribed_at
    }
}
