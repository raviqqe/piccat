//! A trade store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresTradeStore;
pub use self::turso::TursoTradeStore;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{Order, OrderFulfillment, OrderValue, store::StoreError};
use uuid::Uuid;

/// A trade store.
#[async_trait]
pub trait TradeStore {
    /// Updates an order result.
    ///
    /// The latest result wins so that follow-up events from the broker
    /// (e.g. a final fill that supersedes a partial one) overwrite the
    /// previously stored value. Returns `true` when no result existed
    /// for the order ID before this call and `false` when an existing
    /// result was overwritten, so that callers can avoid double-counting
    /// metrics on broker stream replays.
    async fn update_order_result(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<bool, StoreError>;

    /// Returns orders within a time range.
    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        account: Uuid,
    ) -> Result<Vec<Order>, StoreError>;

    /// Returns order results within a time range.
    async fn order_results(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        account: Uuid,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError>;

    /// Returns an order and its result.
    async fn order_result(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError>;

    /// Returns an order and its result for an account.
    async fn order_result_for_account(
        &self,
        order_id: Uuid,
        account: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError>;

    /// Creates an order.
    async fn create_order(
        &self,
        order: &OrderValue,
        rationale: &str,
        account: Uuid,
    ) -> Result<Order, StoreError>;
}
