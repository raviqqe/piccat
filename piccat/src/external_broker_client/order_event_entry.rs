//! An order event entry.

use crate::AccountId;
use piccat_core::OrderEventValue;
use uuid::Uuid;

/// An order event entry.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderEventEntry {
    /// An account.
    pub account: AccountId,
    /// An external order ID.
    pub external_id: String,
    /// An order ID.
    pub order_id: Option<Uuid>,
    /// An event.
    pub event: OrderEventValue,
    /// Whether an event is replayed.
    pub replayed: bool,
}
