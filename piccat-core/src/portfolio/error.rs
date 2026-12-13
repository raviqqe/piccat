//! A portfolio error.

use crate::ContractId;
use thiserror::Error;

/// A portfolio error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum PortfolioError {
    /// A position currency missing.
    #[error("currency missing for position: {0}")]
    PositionCurrencyMissing(ContractId),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_missing_position_currency() {
        assert_eq!(
            PortfolioError::PositionCurrencyMissing(ContractId::new(42)).to_string(),
            "currency missing for position: 42",
        );
    }
}
