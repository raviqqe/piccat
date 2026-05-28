//! A report error.

use crate::{ReportClientError, TotalValueError};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use gigi::ClientError;
use mafty::{ContractId, PortfolioError, StoreError};

/// A report error.
#[derive(Debug)]
pub enum ReportError {
    /// A broker client error.
    Broker(ClientError),
    /// A report client error.
    Client(ReportClientError),
    /// A contract not found.
    ContractNotFound(ContractId),
    /// A portfolio error.
    Portfolio(PortfolioError),
    /// A store error.
    Store(StoreError),
}

impl Display for ReportError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Broker(error) => write!(formatter, "broker: {error}"),
            Self::Client(error) => write!(formatter, "client: {error}"),
            Self::ContractNotFound(id) => write!(formatter, "contract not found: {id}"),
            Self::Portfolio(error) => write!(formatter, "portfolio: {error}"),
            Self::Store(error) => write!(formatter, "store: {error}"),
        }
    }
}

impl Error for ReportError {}

impl From<ClientError> for ReportError {
    fn from(error: ClientError) -> Self {
        Self::Broker(error)
    }
}

impl From<ReportClientError> for ReportError {
    fn from(error: ReportClientError) -> Self {
        Self::Client(error)
    }
}

impl From<StoreError> for ReportError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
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
    use gigi::ConversionError;

    #[test]
    fn display_broker() {
        assert_eq!(
            ReportError::Broker(ClientError::Conversion(ConversionError::MissingField(
                "symbol"
            )))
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
