//! A trade store.

mod error;
#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakeTradeStore;
pub use self::{error::StoreError, postgres::PostgresTradeStore};
use crate::{Order, OrderSubmission, TradeDecision};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::any::Any;
use uuid::Uuid;

/// A persistent store for trade history and agent state.
#[async_trait]
pub trait TradeStore: Any {
    /// Records an order.
    async fn create_order(&self, order: &Order) -> Result<(), StoreError>;

    /// Records an order submission.
    async fn create_order_submission(&self, submission: &OrderSubmission)
    -> Result<(), StoreError>;

    /// Updates the fulfilled status of an order submission.
    async fn update_order_submission(
        &self,
        order_id: Uuid,
        fulfilled: bool,
    ) -> Result<(), StoreError>;

    /// Records a trade decision.
    async fn create_decision(&self, decision: &TradeDecision) -> Result<(), StoreError>;

    /// Returns all orders within a time range.
    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError>;

    /// Returns all order submissions within a time range.
    async fn order_submissions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<OrderSubmission>, StoreError>;
}
