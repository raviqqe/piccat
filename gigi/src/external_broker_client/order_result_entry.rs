//! An order result entry.

use pickat_core::OrderFulfillment;
use uuid::Uuid;

/// An order result entry.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderResultEntry {
    /// An account.
    pub account: Uuid,
    /// An external order ID.
    pub external_id: String,
    /// A result.
    pub result: Result<OrderFulfillment, String>,
}
