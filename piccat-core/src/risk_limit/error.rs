//! A risk limit error.

use crate::ContractId;
use rust_decimal::Decimal;
use thiserror::Error;

/// A risk limit error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum RiskLimitError {
    /// An insufficient cash reserve.
    #[error("insufficient cash reserve: {ratio} < {min_ratio}")]
    InsufficientCashReserve {
        /// A predicted ratio.
        ratio: Decimal,
        /// A minimum ratio.
        min_ratio: Decimal,
    },
    /// Missing market data for a contract.
    #[error("market data missing for {0}")]
    MarketDataMissing(ContractId),
    /// An out-of-range maximum position ratio.
    #[error("maximum position ratio {0} out of range [0, 1]")]
    MaxPositionRatio(Decimal),
    /// An out-of-range minimum cash reserve ratio.
    #[error("minimum cash reserve ratio {0} out of range [0, 1]")]
    MinCashReserveRatio(Decimal),
    /// A position size exceeding the maximum.
    #[error("position size exceeded: {ratio} > {max_ratio}")]
    PositionSizeExceeded {
        /// A predicted ratio.
        ratio: Decimal,
        /// A maximum ratio.
        max_ratio: Decimal,
    },
    /// An unhealthy portfolio with no value.
    #[error("unhealthy portfolio state")]
    UnhealthyPortfolio,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_insufficient_cash_reserve() {
        assert_eq!(
            RiskLimitError::InsufficientCashReserve {
                ratio: Decimal::new(4, 1),
                min_ratio: Decimal::new(5, 1),
            }
            .to_string(),
            "insufficient cash reserve: 0.4 < 0.5",
        );
    }

    #[test]
    fn display_missing_market_data() {
        assert_eq!(
            RiskLimitError::MarketDataMissing(ContractId::new(42)).to_string(),
            "market data missing for 42",
        );
    }

    #[test]
    fn display_out_of_range_max_position_ratio() {
        assert_eq!(
            RiskLimitError::MaxPositionRatio(Decimal::new(15, 1)).to_string(),
            "maximum position ratio 1.5 out of range [0, 1]",
        );
    }

    #[test]
    fn display_out_of_range_min_cash_reserve_ratio() {
        assert_eq!(
            RiskLimitError::MinCashReserveRatio(Decimal::new(-1, 1)).to_string(),
            "minimum cash reserve ratio -0.1 out of range [0, 1]",
        );
    }

    #[test]
    fn display_exceeded_position_size() {
        assert_eq!(
            RiskLimitError::PositionSizeExceeded {
                ratio: Decimal::new(6, 1),
                max_ratio: Decimal::new(5, 1),
            }
            .to_string(),
            "position size exceeded: 0.6 > 0.5",
        );
    }

    #[test]
    fn display_unhealthy_portfolio() {
        assert_eq!(
            RiskLimitError::UnhealthyPortfolio.to_string(),
            "unhealthy portfolio state",
        );
    }
}
