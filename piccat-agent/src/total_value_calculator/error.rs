//! A total value calculator error.

use piccat::ClientError;
use piccat_core::PortfolioError;
use thiserror::Error;

/// A total value calculator error.
#[derive(Debug, Error)]
pub enum TotalValueError {
    /// A broker client error.
    #[error("broker: {0}")]
    Broker(#[from] ClientError),
    /// A portfolio error.
    #[error("portfolio: {0}")]
    Portfolio(#[from] PortfolioError),
}
