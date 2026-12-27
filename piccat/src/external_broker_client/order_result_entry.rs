//! An order result entry.

use crate::AccountId;
use piccat_core::OrderFulfillment;

/// An order result entry.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderResultEntry {
    /// An account.
    pub account: AccountId,
    /// An external order ID.
    pub external_id: String,
    /// A result.
    pub result: Result<OrderFulfillment, String>,
}
