//! A report error.

use crate::{ReportClientError, TotalValueError};
use piccat::ClientError;
use piccat_core::{ContractId, PortfolioError, StoreError};
use thiserror::Error;

/// A report error.
#[derive(Debug, Error)]
pub enum ReportError {
    /// A broker client error.
    #[error("broker: {0}")]
    Broker(#[from] ClientError),
    /// A report client error.
    #[error("client: {0}")]
    Client(#[from] ReportClientError),
    /// A contract not found.
    #[error("contract not found: {0}")]
    ContractNotFound(ContractId),
    /// A reporting interval extending before the minimum timestamp.
    #[error("reporting interval out of range")]
    IntervalOutOfRange,
    /// A portfolio error.
    #[error("portfolio: {0}")]
    Portfolio(#[source] PortfolioError),
    /// A store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
}

impl From<TotalValueError> for ReportError {
    fn from(error: TotalValueError) -> Self {
        match error {
            TotalValueError::Broker(error) => Self::Broker(error),
            TotalValueError::Portfolio(error) => Self::Portfolio(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use piccat::grpc::DecodeError;

    #[test]
    fn display_broker() {
        assert_eq!(
            ReportError::Broker(ClientError::Decode(DecodeError::MissingField("symbol")))
                .to_string(),
            "broker: missing field: symbol",
        );
    }

    #[test]
    fn display_client() {
        assert_eq!(
            ReportError::Client(ReportClientError::new("throttled")).to_string(),
            "client: throttled",
        );
    }

    #[test]
    fn display_contract_not_found() {
        assert_eq!(
            ReportError::ContractNotFound(ContractId::new(42)).to_string(),
            "contract not found: 42",
        );
    }

    #[test]
    fn display_interval_out_of_range() {
        assert_eq!(
            ReportError::IntervalOutOfRange.to_string(),
            "reporting interval out of range",
        );
    }

    #[test]
    fn display_portfolio() {
        assert_eq!(
            ReportError::Portfolio(PortfolioError::PositionCurrencyMissing(ContractId::new(42)))
                .to_string(),
            "portfolio: currency missing for position: 42",
        );
    }

    #[test]
    fn display_store() {
        assert_eq!(
            ReportError::Store(StoreError::new("offline")).to_string(),
            "store: offline",
        );
    }
}
