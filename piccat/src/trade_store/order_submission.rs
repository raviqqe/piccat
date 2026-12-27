//! An order submission.

use crate::{AccountId, ClientId};
use piccat_core::Order;

/// An order submission.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderSubmission {
    order: Order,
    rationale: String,
    client: ClientId,
    account: AccountId,
}

impl OrderSubmission {
    /// Creates an order submission.
    pub const fn new(
        order: Order,
        rationale: String,
        client: ClientId,
        account: AccountId,
    ) -> Self {
        Self {
            order,
            rationale,
            client,
            account,
        }
    }

    /// Returns an order.
    pub const fn order(&self) -> &Order {
        &self.order
    }

    /// Returns a client.
    pub const fn client(&self) -> ClientId {
        self.client
    }

    /// Converts the submission into its order.
    pub fn into_order(self) -> Order {
        self.order
    }
}
