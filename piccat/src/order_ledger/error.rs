//! An order ledger error.

use piccat_core::{Currency, StoreError};
use thiserror::Error;
use tokio::task::JoinError;
use uuid::Uuid;

/// An order ledger error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum OrderLedgerError {
    /// A commission currency mismatch.
    #[error("commission currency mismatch for order {order_id}: {currency}")]
    CommissionCurrencyMismatch {
        /// An order ID.
        order_id: Uuid,
        /// A currency.
        currency: Currency,
    },
    /// An invalid sequence.
    #[error("invalid sequence: {0}")]
    InvalidSequence(u64),
    /// A task join error.
    #[error("join: {0}")]
    Join(String),
    /// An order not found.
    #[error("order {0} not found")]
    OrderNotFound(Uuid),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
}

impl From<JoinError> for OrderLedgerError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_commission_currency_mismatch() {
        let order_id = Uuid::now_v7();

        assert_eq!(
            OrderLedgerError::CommissionCurrencyMismatch {
                order_id,
                currency: Currency::Jpy,
            }
            .to_string(),
            format!("commission currency mismatch for order {order_id}: JPY"),
        );
    }

    #[test]
    fn display_invalid_sequence() {
        assert_eq!(
            OrderLedgerError::InvalidSequence(42).to_string(),
            "invalid sequence: 42",
        );
    }

    #[test]
    fn display_join() {
        assert_eq!(
            OrderLedgerError::Join("cancelled".into()).to_string(),
            "join: cancelled",
        );
    }

    #[test]
    fn display_order_not_found() {
        let order_id = Uuid::now_v7();

        assert_eq!(
            OrderLedgerError::OrderNotFound(order_id).to_string(),
            format!("order {order_id} not found"),
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            OrderLedgerError::Store(StoreError::new("connection lost")).to_string(),
            "store: connection lost",
        );
    }
}
