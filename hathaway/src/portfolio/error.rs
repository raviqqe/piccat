//! A portfolio error.

use crate::ContractId;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A portfolio error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PortfolioError {
    /// A position currency missing.
    PositionCurrencyMissing(ContractId),
}

impl Display for PortfolioError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::PositionCurrencyMissing(contract_id) => {
                write!(formatter, "currency missing for position: {contract_id}")
            }
        }
    }
}

impl Error for PortfolioError {}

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
