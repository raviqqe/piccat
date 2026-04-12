//! A trade store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresTradeStore;
pub use self::turso::TursoTradeStore;
use crate::{Order, OrderFulfillment, OrderValue, store::StoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

/// A trade store.
#[async_trait]
pub trait TradeStore {
    /// Updates an order with its result.
    async fn update_order_result(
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

    /// Returns order results within a time range.
    async fn order_results(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError>;

    /// Returns an order and its result by an order ID.
    async fn order_result(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError>;

    /// Creates an order.
    async fn create_order(
        &self,
        order: &OrderValue,
        rationale: &str,
        paper: bool,
    ) -> Result<Order, StoreError>;
}
