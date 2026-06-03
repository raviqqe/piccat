//! An order result entry.

use mafty::OrderFulfillment;

/// An order result entry.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderResultEntry {
    /// An external order ID.
    pub external_id: String,
    /// A result.
    pub result: Result<OrderFulfillment, String>,
}
