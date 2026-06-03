//! A broker error.

use crate::{bar_builder::BarBuilderError, external_broker_client::ExternalBrokerClientError};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use mafty::{ContractId, ContractValue, JobError, PortfolioError, StoreError};
use tokio::task::JoinError;
use uuid::Uuid;

/// A broker error.
#[derive(Debug, Eq, PartialEq)]
pub enum BrokerError {
    /// An account not found.
    AccountNotFound(Uuid),
    /// A bar builder error.
    BarBuilder(BarBuilderError),
    /// A broker client error.
    Client(ExternalBrokerClientError),
    /// Contract news has not been subscribed to.
    ContractNewsNotSubscribed(ContractId),
    /// A contract not available at the broker.
    ContractNotAvailable(ContractValue),
    /// A contract not subscribed.
    ContractNotSubscribed(ContractId),
    /// A decimal conversion error.
    Decimal(String),
    /// An external order not found.
    ExternalOrderNotFound(String),
    /// A job error.
    Job(JobError),
    /// A task join error.
    Join(String),
    /// The broad tape news stream from the broker client ended unexpectedly.
    NewsStreamEnded,
    /// An order has already completed.
    OrderAlreadyCompleted(Uuid),
    /// An order not found.
    OrderNotFound(Uuid),
    /// The order result stream from the broker client ended unexpectedly.
    OrderResultStreamEnded,
    /// A portfolio error.
    Portfolio(PortfolioError),
    /// A store error.
    Store(String),
}

impl Error for BrokerError {}

impl Display for BrokerError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::AccountNotFound(account) => write!(formatter, "account {account} not found"),
            Self::BarBuilder(error) => write!(formatter, "{error}"),
            Self::Client(error) => write!(formatter, "{error}"),
            Self::ContractNewsNotSubscribed(contract_id) => {
                write!(formatter, "contract {contract_id} news not subscribed")
            }
            Self::ContractNotAvailable(value) => write!(
                formatter,
                "contract {} ({}/{}) not available",
                value.symbol(),
                value.currency(),
                value.exchange(),
            ),
            Self::ContractNotSubscribed(contract_id) => {
                write!(formatter, "contract {contract_id} not subscribed")
            }
            Self::Decimal(message) => write!(formatter, "{message}"),
            Self::ExternalOrderNotFound(id) => {
                write!(formatter, "external order {id} not found")
            }
            Self::Job(error) => write!(formatter, "job: {error}"),
            Self::Join(message) => write!(formatter, "join: {message}"),
            Self::NewsStreamEnded => write!(formatter, "news stream ended"),
            Self::OrderAlreadyCompleted(id) => {
                write!(formatter, "order {id} already completed")
            }
            Self::OrderNotFound(id) => {
                write!(formatter, "order {id} not found")
            }
            Self::OrderResultStreamEnded => write!(formatter, "order result stream ended"),
            Self::Portfolio(error) => write!(formatter, "portfolio: {error}"),
            Self::Store(message) => write!(formatter, "store: {message}"),
        }
    }
}

impl From<BarBuilderError> for BrokerError {
    fn from(error: BarBuilderError) -> Self {
        Self::BarBuilder(error)
    }
}

impl From<ExternalBrokerClientError> for BrokerError {
    fn from(error: ExternalBrokerClientError) -> Self {
        Self::Client(error)
    }
}

impl From<rust_decimal::Error> for BrokerError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::Decimal(error.to_string())
    }
}

impl From<JobError> for BrokerError {
    fn from(error: JobError) -> Self {
        Self::Job(error)
    }
}

impl From<JoinError> for BrokerError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

impl From<PortfolioError> for BrokerError {
    fn from(error: PortfolioError) -> Self {
        Self::Portfolio(error)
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
    use mafty::Currency;

    #[test]
    fn display_bar_builder() {
        use chrono::TimeZone;

        let time = chrono::Utc
            .with_ymd_and_hms(2026, 5, 21, 14, 37, 30)
            .unwrap();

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
    fn display_contract_news_not_subscribed() {
        assert_eq!(
            BrokerError::ContractNewsNotSubscribed(ContractId::new(42)).to_string(),
            "contract 42 news not subscribed",
        );
    }

    #[test]
    fn display_contract_not_available() {
        assert_eq!(
            BrokerError::ContractNotAvailable(ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .to_string(),
            "contract AAPL (USD/SMART) not available",
        );
    }

    #[test]
    fn display_contract_not_subscribed() {
        assert_eq!(
            BrokerError::ContractNotSubscribed(ContractId::new(42)).to_string(),
            "contract 42 not subscribed",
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
    fn display_external_order_not_found() {
        assert_eq!(
            BrokerError::ExternalOrderNotFound("ext-1".into()).to_string(),
            "external order ext-1 not found",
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
    fn display_news_stream_ended() {
        assert_eq!(
            BrokerError::NewsStreamEnded.to_string(),
            "news stream ended",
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
    fn display_order_result_stream_ended() {
        assert_eq!(
            BrokerError::OrderResultStreamEnded.to_string(),
            "order result stream ended",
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
