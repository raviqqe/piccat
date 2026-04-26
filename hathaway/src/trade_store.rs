//! A trade store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresTradeStore;
pub use self::turso::TursoTradeStore;
use crate::{BrokerKind, ExternalOrder, Order, OrderFulfillment, OrderValue, store::StoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

/// A trade store.
#[async_trait]
pub trait TradeStore {
    /// Records the external order assigned by a broker for an order.
    // TODO Split an external order store.
    async fn create_external_order(
        &self,
        order_id: Uuid,
        broker: BrokerKind,
        external_order: &ExternalOrder,
    ) -> Result<(), StoreError>;

    /// Returns the broker and external order recorded for an order.
    async fn external_order(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(BrokerKind, ExternalOrder)>, StoreError>;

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
