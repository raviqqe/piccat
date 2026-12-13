//! A broker subscription.

mod kind;

pub use self::kind::{SubscriptionKind, SubscriptionKindError};
use jiff::Timestamp;
use piccat_core::ContractId;

/// A broker subscription.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Subscription {
    contract_id: ContractId,
    kind: SubscriptionKind,
    subscribed_at: Timestamp,
}

impl Subscription {
    /// Creates a subscription.
    pub const fn new(
        contract_id: ContractId,
        kind: SubscriptionKind,
        subscribed_at: Timestamp,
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
    pub const fn subscribed_at(&self) -> Timestamp {
        self.subscribed_at
    }
}
