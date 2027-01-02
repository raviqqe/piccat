//! A trade store.

mod order_submission;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
#[cfg(any(test, feature = "turso"))]
mod turso;

pub use self::order_submission::OrderSubmission;
#[cfg(feature = "postgres")]
pub use self::postgres::PostgresTradeStore;
#[cfg(any(test, feature = "turso"))]
pub use self::turso::TursoTradeStore;
use crate::{AccountId, ClientId, ClientIdError};
use async_trait::async_trait;
use jiff::Timestamp;
use piccat_core::{Order, OrderFulfillment, OrderValue, store::StoreError};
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

    /// Returns an order submission.
    async fn order_submission(&self, order_id: Uuid)
    -> Result<Option<OrderSubmission>, StoreError>;

    /// Creates an order unless its ID is already used.
    async fn create_order(
        &self,
        id: Uuid,
        order: &OrderValue,
        rationale: &str,
        client: ClientId,
        account: AccountId,
    ) -> Result<Option<Order>, StoreError>;
}

impl From<ClientIdError> for StoreError {
    fn from(error: ClientIdError) -> Self {
        Self::new(error)
    }
}
