//! A trade store.

mod error;
#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakeTradeStore;
pub use self::{error::StoreError, postgres::PostgresTradeStore};
use crate::{Order, OrderFulfillment, OrderSubmission, TradeDecision};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

/// A persistent store for trade history and agent state.
#[async_trait]
pub trait TradeStore {
    /// Records an order submission.
    async fn create_order_submission(&self, submission: &OrderSubmission)
    -> Result<(), StoreError>;

    /// Records the result of an order submission.
    async fn update_order_submission(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<(), StoreError>;

    /// Records a trade decision and returns created orders.
    async fn create_decision(&self, decision: &TradeDecision) -> Result<Vec<Order>, StoreError>;

    /// Returns all orders within a time range.
    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError>;

    /// Returns concluded order submissions within a time range based on
    /// conclusion time, paired with their orders.
    async fn order_submissions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, OrderSubmission)>, StoreError>;
}
