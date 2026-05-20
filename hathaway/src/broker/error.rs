//! A broker error.

use crate::{
    ContractId, ContractValue, JobError, PortfolioError, StoreError,
    broker_client::BrokerClientError,
};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use tokio::task::JoinError;
use uuid::Uuid;

/// A broker error.
#[derive(Debug, Eq, PartialEq)]
pub enum BrokerError {
    /// A broker client error.
    Client(BrokerClientError),
    /// A contract not available at the broker.
    ContractNotAvailable(ContractValue),
    /// A contract not subscribed.
    ContractNotSubscribed(ContractId),
    /// An external order not found.
    ExternalOrderNotFound(String),
    /// A job error.
    Job(JobError),
    /// News has not been subscribed to.
    NewsNotSubscribed,
    /// Contract news has not been subscribed to.
    ContractNewsNotSubscribed(ContractId),
    /// A task join error.
    Join(String),
    /// An order not found.
    OrderNotFound(Uuid),
    /// A portfolio error.
    Portfolio(PortfolioError),
    /// A store error.
    Store(String),
}

impl Error for BrokerError {}

impl Display for BrokerError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Client(error) => write!(formatter, "{error}"),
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
            Self::ExternalOrderNotFound(id) => {
                write!(formatter, "external order {id} not found")
            }
            Self::Job(error) => write!(formatter, "job: {error}"),
            Self::NewsNotSubscribed => write!(formatter, "news not subscribed"),
            Self::ContractNewsNotSubscribed(contract_id) => {
                write!(formatter, "contract {contract_id} news not subscribed")
            }
            Self::Join(message) => write!(formatter, "join: {message}"),
            Self::OrderNotFound(id) => {
                write!(formatter, "order {id} not found")
            }
            Self::Portfolio(error) => write!(formatter, "portfolio: {error}"),
            Self::Store(message) => write!(formatter, "store: {message}"),
        }
    }
}

impl From<BrokerClientError> for BrokerError {
    fn from(error: BrokerClientError) -> Self {
        Self::Client(error)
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

    #[test]
    fn display_client() {
        assert_eq!(
            BrokerError::Client(BrokerClientError::new("refused")).to_string(),
            "refused",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            BrokerError::Store("connection lost".into()).to_string(),
            "store: connection lost",
        );
    }

    #[test]
    fn display_contract_not_available() {
        assert_eq!(
            BrokerError::ContractNotAvailable(ContractValue::new(
                "AAPL".into(),
                crate::Currency::Usd,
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
    fn display_contract_news_not_subscribed() {
        assert_eq!(
            BrokerError::ContractNewsNotSubscribed(ContractId::new(42)).to_string(),
            "contract 42 news not subscribed",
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
    fn display_portfolio() {
        assert_eq!(
            BrokerError::Portfolio(PortfolioError::PositionCurrencyMissing(ContractId::new(7)))
                .to_string(),
            "portfolio: currency missing for position: 7",
        );
    }
}
