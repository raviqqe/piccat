//! Error types.

use crate::{AiError, BrokerError, CacheError, SecretError, StoreError};
use core::{
    error::Error as StdError,
    fmt::{self, Display, Formatter},
};
use rust_decimal::Decimal;

/// An error.
#[derive(Debug, PartialEq)]
pub enum Error {
    /// An AI client error.
    Ai(AiError),
    /// A broker error.
    Broker(BrokerError),
    /// A cache error.
    Cache(CacheError),
    /// An insufficient cash reserve.
    InsufficientCashReserve {
        /// A predicted ratio.
        ratio: Decimal,
        /// A minimum ratio.
        minimum_ratio: Decimal,
    },
    /// Missing market data for a symbol.
    MissingMarketData(String),
    /// A position size exceeding the maximum.
    PositionSizeExceeded {
        /// An estimated cost.
        estimated: Decimal,
        /// A maximum position size.
        maximum: Decimal,
    },
    /// A secret store error.
    Secret(SecretError),
    /// A trade store error.
    Store(StoreError),
}

impl StdError for Error {}

impl Display for Error {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Ai(error) => write!(formatter, "AI: {error}"),
            Self::Broker(error) => write!(formatter, "broker: {error}"),
            Self::Cache(error) => write!(formatter, "cache: {error}"),
            Self::InsufficientCashReserve {
                ratio,
                minimum_ratio,
            } => {
                write!(
                    formatter,
                    "insufficient cash reserve: ratio {ratio}, minimum {minimum_ratio}"
                )
            }
            Self::MissingMarketData(symbol) => {
                write!(formatter, "missing market data for {symbol}")
            }
            Self::PositionSizeExceeded { estimated, maximum } => {
                write!(
                    formatter,
                    "position size exceeded: estimated {estimated}, maximum {maximum}"
                )
            }
            Self::Secret(error) => write!(formatter, "secret: {error}"),
            Self::Store(error) => write!(formatter, "store: {error}"),
        }
    }
}

impl From<AiError> for Error {
    fn from(error: AiError) -> Self {
        Self::Ai(error)
    }
}

impl From<BrokerError> for Error {
    fn from(error: BrokerError) -> Self {
        Self::Broker(error)
    }
}

impl From<CacheError> for Error {
    fn from(error: CacheError) -> Self {
        Self::Cache(error)
    }
}

impl From<SecretError> for Error {
    fn from(error: SecretError) -> Self {
        Self::Secret(error)
    }
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn display_insufficient_cash_reserve() {
        assert_eq!(
            Error::InsufficientCashReserve {
                ratio: Decimal::new(3, 2),
                minimum_ratio: Decimal::new(50, 2),
            }
            .to_string(),
            "insufficient cash reserve: ratio 0.03, minimum 0.50",
        );
    }

    #[test]
    fn display_missing_market_data() {
        assert_eq!(
            Error::MissingMarketData("AAPL".into()).to_string(),
            "missing market data for AAPL",
        );
    }

    #[test]
    fn display_position_size_exceeded() {
        assert_eq!(
            Error::PositionSizeExceeded {
                estimated: Decimal::new(50000, 2),
                maximum: Decimal::new(10000, 2),
            }
            .to_string(),
            "position size exceeded: estimated 500.00, maximum 100.00",
        );
    }

    #[test]
    fn convert_ai_error() {
        let error: Error = AiError::Other("timeout".into()).into();

        assert_eq!(error.to_string(), "AI: timeout");
    }
}
