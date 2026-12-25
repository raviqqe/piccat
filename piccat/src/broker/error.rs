//! A broker error.

use crate::{bar_builder::BarBuilderError, external_broker_client::ExternalBrokerClientError};
use piccat_core::{ContractId, ContractValue, JobError, PortfolioError, SecurityType, StoreError};
use thiserror::Error;
use tokio::task::JoinError;
use uuid::Uuid;

/// A broker error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum BrokerError {
    /// An account not found.
    #[error("account {0} not found")]
    AccountNotFound(Uuid),
    /// A bar builder error.
    #[error(transparent)]
    BarBuilder(#[from] BarBuilderError),
    /// A broker client error.
    #[error(transparent)]
    Client(#[from] ExternalBrokerClientError),
    /// A contract details query error.
    #[error(
        "details of contract {id} ({}, {}/{}): {error}",
        .value.symbol(),
        .value.currency(),
        .value.exchange(),
    )]
    ContractDetails {
        /// A contract ID.
        id: ContractId,
        /// A contract value.
        value: Box<ContractValue>,
        /// A broker client error.
        error: ExternalBrokerClientError,
    },
    /// A contract not available at the broker.
    #[error(
        "contract {} ({}/{}) not available",
        .0.symbol(),
        .0.currency(),
        .0.exchange(),
    )]
    ContractNotAvailable(Box<ContractValue>),
    /// A decimal conversion error.
    #[error("{0}")]
    Decimal(String),
    /// A job error.
    #[error("job: {0}")]
    Job(#[from] JobError),
    /// A task join error.
    #[error("join: {0}")]
    Join(String),
    /// An order has already completed.
    #[error("order {0} already completed")]
    OrderAlreadyCompleted(Uuid),
    /// An order not found.
    #[error("order {0} not found")]
    OrderNotFound(Uuid),
    /// An order not supported for a security type.
    #[error("orders for contract {id} not supported: {security_type}")]
    OrderNotSupported {
        /// A contract ID.
        id: ContractId,
        /// A security type.
        security_type: SecurityType,
    },
    /// A portfolio error.
    #[error("portfolio: {0}")]
    Portfolio(#[from] PortfolioError),
    /// A store error.
    #[error("store: {0}")]
    Store(String),
}

impl From<rust_decimal::Error> for BrokerError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::Decimal(error.to_string())
    }
}

impl From<JoinError> for BrokerError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

impl From<StoreError> for BrokerError {
    fn from(error: StoreError) -> Self {
        Self::Store(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;
    use piccat_core::Currency;
    use rust_decimal::Decimal;

    #[test]
    fn display_bar_builder() {
        let time = "2026-05-21T14:37:30Z".parse().unwrap();

        assert_eq!(
            BrokerError::BarBuilder(BarBuilderError::OutOfOrder(time)).to_string(),
            "out-of-order trade at 2026-05-21 14:37:30 UTC",
        );
    }

    #[test]
    fn display_client() {
        assert_eq!(
            BrokerError::Client(ExternalBrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_contract_details() {
        assert_eq!(
            BrokerError::ContractDetails {
                id: ContractId::new(1),
                value: ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                )
                .into(),
                error: ExternalBrokerClientError::new("refused"),
            }
            .to_string(),
            "details of contract 1 (AAPL, USD/SMART): refused",
        );
    }

    #[test]
    fn display_contract_not_available() {
        assert_eq!(
            BrokerError::ContractNotAvailable(
                ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                )
                .into(),
            )
            .to_string(),
            "contract AAPL (USD/SMART) not available",
        );
    }

    #[test]
    fn display_decimal() {
        assert_eq!(
            BrokerError::Decimal("number too large".into()).to_string(),
            "number too large",
        );
    }

    #[test]
    fn display_join() {
        assert_eq!(
            BrokerError::Join("cancelled".into()).to_string(),
            "join: cancelled",
        );
    }

    #[test]
    fn display_order_already_completed() {
        let id = Uuid::now_v7();

        assert_eq!(
            BrokerError::OrderAlreadyCompleted(id).to_string(),
            format!("order {id} already completed"),
        );
    }

    #[test]
    fn display_order_not_found() {
        let id = Uuid::now_v7();

        assert_eq!(
            BrokerError::OrderNotFound(id).to_string(),
            format!("order {id} not found"),
        );
    }

    #[test]
    fn display_order_not_supported() {
        assert_eq!(
            BrokerError::OrderNotSupported {
                id: ContractId::new(1),
                security_type: SecurityType::Future {
                    last_trading_day: date(2026, 12, 18),
                    multiplier: Decimal::new(50, 0),
                    trading_class: "ES".into(),
                },
            }
            .to_string(),
            "orders for contract 1 not supported: future",
        );
    }

    #[test]
    fn display_account_not_found() {
        assert_eq!(
            BrokerError::AccountNotFound(Uuid::nil()).to_string(),
            "account 00000000-0000-0000-0000-000000000000 not found",
        );
    }

    #[test]
    fn display_portfolio() {
        assert_eq!(
            BrokerError::Portfolio(PortfolioError::PositionCurrencyMissing(ContractId::new(7)))
                .to_string(),
            "portfolio: currency missing for position: 7",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            BrokerError::Store("connection lost".into()).to_string(),
            "store: connection lost",
        );
    }
}
