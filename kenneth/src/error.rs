//! Error types.

use crate::AlgorithmError;
use gigi::ClientError;
use mafty::RiskLimitError;
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::task::JoinError;

/// An error.
#[derive(Debug, Error)]
pub enum Error {
    /// An algorithm error.
    #[error("algorithm: {0}")]
    Algorithm(#[from] AlgorithmError),
    /// A broker client error.
    #[error("broker: {0}")]
    Broker(#[from] ClientError),
    /// A decimal error.
    #[error(transparent)]
    Decimal(#[from] rust_decimal::Error),
    /// An invalid target position.
    #[error("invalid target position: {0}")]
    InvalidTargetPosition(Decimal),
    /// A task join error.
    #[error("join: {0}")]
    Join(String),
    /// A look-back duration overflowed when subtracted from a bar time.
    #[error("look-back duration overflow")]
    LookBackOverflow,
    /// A risk limit error.
    #[error("risk limit: {0}")]
    RiskLimit(#[from] RiskLimitError),
}

impl From<JoinError> for Error {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_invalid_target_position() {
        assert_eq!(
            Error::InvalidTargetPosition(Decimal::new(-1, 0)).to_string(),
            "invalid target position: -1",
        );
    }

    #[test]
    fn display_risk_limit_error() {
        assert_eq!(
            Error::RiskLimit(RiskLimitError::UnhealthyPortfolio).to_string(),
            "risk limit: unhealthy portfolio state",
        );
    }
}
