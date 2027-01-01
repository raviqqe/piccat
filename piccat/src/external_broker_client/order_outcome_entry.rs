//! An order outcome entry.

use crate::AccountId;
use piccat_core::OrderFulfillment;

/// An order outcome entry.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderOutcomeEntry {
    /// An account.
    pub account: AccountId,
    /// An external order ID.
    pub external_id: String,
    /// An outcome.
    pub outcome: Result<OrderFulfillment, String>,
}
