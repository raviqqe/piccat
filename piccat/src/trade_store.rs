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
use piccat_core::{
    Order, OrderEvent, OrderEventValue, OrderFulfillment, OrderValue, store::StoreError,
};
use uuid::Uuid;

/// A trade store.
#[async_trait]
pub trait TradeStore {
    /// Updates an order outcome.
    ///
    /// The latest outcome wins so that follow-up events from the broker
    /// (e.g. a final fill that supersedes a partial one) overwrite the
    /// previously stored value. Returns `true` when no outcome existed
    /// for the order ID before this call and `false` when an existing
    /// outcome was overwritten, so that callers can avoid double-counting
    /// metrics on broker stream replays.
    async fn update_order_outcome(
        &self,
        order_id: Uuid,
        outcome: &Result<OrderFulfillment, String>,
    ) -> Result<bool, StoreError>;

    /// Returns orders within a time range.
    async fn orders(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<Order>, StoreError>;

    /// Returns order outcomes within a time range.
    async fn order_outcomes(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError>;

    /// Returns an order and its outcome.
    async fn order_outcome(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError>;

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
