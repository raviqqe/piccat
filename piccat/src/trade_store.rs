//! A trade store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresTradeStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoTradeStore;
use crate::AccountId;
use async_trait::async_trait;
use jiff::Timestamp;
use piccat_core::{Order, OrderEvent, OrderEventValue, OrderValue, store::StoreError};
use uuid::Uuid;

/// A trade store.
#[async_trait]
pub trait TradeStore {
    /// Returns orders within a time range.
    async fn orders(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<Order>, StoreError>;

    /// Creates an order.
    async fn create_order(
        &self,
        order: &OrderValue,
        rationale: &str,
        account: AccountId,
    ) -> Result<Order, StoreError>;

    /// Creates an order event.
    async fn create_order_event(
        &self,
        order_id: Uuid,
        event: &OrderEventValue,
    ) -> Result<OrderEvent, StoreError>;

    /// Returns an order and its events.
    async fn order_ledger(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Vec<OrderEvent>)>, StoreError>;

    /// Returns orders with events within a time range and their events.
    async fn order_ledgers(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Vec<OrderEvent>)>, StoreError>;

    /// Returns order events after a sequence number.
    async fn order_events_after(
        &self,
        sequence: u64,
        account: AccountId,
        limit: usize,
    ) -> Result<Vec<OrderEvent>, StoreError>;

    /// Returns the latest sequence number of order events.
    async fn latest_order_event_sequence(&self) -> Result<Option<u64>, StoreError>;
}
