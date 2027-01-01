//! An error.

use crate::AlgorithmError;
use piccat::ClientError;
use piccat_core::RiskLimitError;
use rust_decimal::Decimal;
use tokio::task::JoinError;
use uuid::Uuid;

/// An error.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// An algorithm error.
    #[error("algorithm: {0}")]
    Algorithm(#[from] AlgorithmError),
    /// A bar stream ended.
    #[error("bar stream ended")]
    BarStreamEnded,
    /// A broker client error.
    #[error("broker: {0}")]
    Broker(#[from] ClientError),
    /// A decimal error.
    #[error(transparent)]
    Decimal(#[from] rust_decimal::Error),
    /// A fractional order quantity.
    #[error("fractional order quantity: {0}")]
    FractionalOrderQuantity(Decimal),
    /// An invalid target position.
    #[error("invalid target position: {0}")]
    InvalidTargetPosition(Decimal),
    /// A task join error.
    #[error("join: {0}")]
    Join(String),
    /// A look-back duration overflowed when subtracted from a bar time.
    #[error("look-back duration overflow")]
    LookBackOverflow,
    /// An order not found.
    #[error("order not found: {0}")]
    OrderNotFound(Uuid),
    /// An order outcome stream ended.
    #[error("order outcome stream ended")]
    OrderOutcomeStreamEnded,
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
    fn display_fractional_order_quantity() {
        assert_eq!(
            Error::FractionalOrderQuantity(Decimal::new(5, 1)).to_string(),
            "fractional order quantity: 0.5",
        );
    }

    #[test]
    fn display_invalid_target_position() {
        assert_eq!(
            Error::InvalidTargetPosition(Decimal::new(-1, 0)).to_string(),
            "invalid target position: -1",
        );
    }

    #[test]
    fn display_order_not_found() {
        assert_eq!(
            Error::OrderNotFound(Uuid::nil()).to_string(),
            "order not found: 00000000-0000-0000-0000-000000000000",
        );
    }

    #[test]
    fn display_risk_limit() {
        assert_eq!(
            Error::RiskLimit(RiskLimitError::UnhealthyPortfolio).to_string(),
            "risk limit: unhealthy portfolio state",
        );
    }
}
