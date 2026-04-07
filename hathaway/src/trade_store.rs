//! A trade store.

mod error;
#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakeTradeStore;
pub use self::{error::StoreError, postgres::PostgresTradeStore};
use crate::{Order, OrderFulfillment, OrderSubmission, OrderValue};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

/// A trade store.
#[async_trait]
pub trait TradeStore {
    /// Creates an order submission.
    async fn create_order_submission(&self, submission: &OrderSubmission)
    -> Result<(), StoreError>;

    /// Updates an order submission with its result.
    // TODO Fix this.
    async fn update_order_submission(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<(), StoreError>;

    /// Returns orders within a time range.
    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError>;

    /// Returns order submissions within a time range.
    // TODO Fix this.
    async fn order_submissions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, OrderSubmission)>, StoreError>;

    /// Returns an order and its submission by an order ID.
    // TODO Fix this.
    async fn order_submission(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, OrderSubmission)>, StoreError>;

    /// Creates an order.
    async fn create_order(&self, order: &OrderValue) -> Result<Order, StoreError>;
}
