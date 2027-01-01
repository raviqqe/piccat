//! An order event entry.

use crate::AccountId;
use piccat_core::OrderEventValue;

/// An order event entry.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderEventEntry {
    /// An account.
    pub account: AccountId,
    /// An external order ID.
    pub external_id: String,
    /// An event.
    pub event: OrderEventValue,
}
