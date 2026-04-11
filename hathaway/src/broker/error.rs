//! A broker error.

use crate::{
    ContractId, ContractValue, JobProcessorError, StoreError, broker_client::BrokerClientError,
};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A broker error.
#[derive(Debug, Eq, PartialEq)]
pub enum BrokerError {
    /// A broker client error.
    Client(BrokerClientError),
    /// A contract not available at the broker.
    ContractNotAvailable(ContractValue),
    /// A contract not subscribed.
    ContractNotSubscribed(ContractId),
    /// A job processor error.
    JobProcessor(JobProcessorError),
    /// No ticks found for a contract.
    NoTickFound(ContractId),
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
            Self::JobProcessor(error) => write!(formatter, "job processor: {error}"),
            Self::NoTickFound(contract_id) => {
                write!(formatter, "no tick found for contract {contract_id}")
            }
            Self::Store(message) => write!(formatter, "store: {message}"),
        }
    }
}

impl From<BrokerClientError> for BrokerError {
    fn from(error: BrokerClientError) -> Self {
        Self::Client(error)
    }
}

impl From<JobProcessorError> for BrokerError {
    fn from(error: JobProcessorError) -> Self {
        Self::JobProcessor(error)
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
    fn display_no_tick_found() {
        assert_eq!(
            BrokerError::NoTickFound(ContractId::new(42)).to_string(),
            "no tick found for contract 42",
        );
    }
}
