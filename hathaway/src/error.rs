//! Error types.

use crate::{
    AiClientError, BrokerError, CacheError, PermanentJobProcessorError, PortfolioError,
    SecretError, StoreError, TransientJobError,
};
use core::{
    error::Error as StdError,
    fmt::{self, Display, Formatter},
};
use rust_decimal::Decimal;

/// An error.
#[derive(Debug, PartialEq)]
pub enum Error {
    /// An AI client error.
    Ai(AiClientError),
    /// A broker error.
    Broker(BrokerError),
    /// A cache error.
    Cache(CacheError),
    /// A decimal error.
    Decimal(rust_decimal::Error),
    /// An insufficient cash reserve.
    InsufficientCashReserve {
        /// A predicted ratio.
        ratio: Decimal,
        /// A minimum ratio.
        min_ratio: Decimal,
    },
    /// A permanent job failure.
    PermanentJobProcessor(PermanentJobProcessorError),
    /// Missing market data for a symbol.
    MissingMarketData(String),
    /// A portfolio error.
    Portfolio(PortfolioError),
    /// A position size exceeding the maximum.
    PositionSizeExceeded {
        /// A predicted ratio.
        ratio: Decimal,
        /// A maximum ratio.
        max_ratio: Decimal,
    },
    /// A rationale that is too short.
    RationaleTooShort {
        /// An actual length.
        length: usize,
        /// A minimum length.
        min_length: usize,
    },
    /// A risk assessment that is too short.
    RiskAssessmentTooShort {
        /// An actual length.
        length: usize,
        /// A minimum length.
        min_length: usize,
    },
    /// A secret store error.
    Secret(SecretError),
    /// A trade store error.
    Store(StoreError),
    /// A transient job failure.
    TransientJob(TransientJobError),
}

impl StdError for Error {}

impl Display for Error {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Ai(error) => write!(formatter, "AI: {error}"),
            Self::Broker(error) => write!(formatter, "broker: {error}"),
            Self::Cache(error) => write!(formatter, "cache: {error}"),
            Self::Decimal(error) => write!(formatter, "{error}"),
            Self::InsufficientCashReserve { ratio, min_ratio } => {
                write!(
                    formatter,
                    "insufficient cash reserve: ratio {ratio}, minimum {min_ratio}"
                )
            }
            Self::PermanentJobProcessor(error) => {
                write!(formatter, "permanent job: {error}")
            }
            Self::MissingMarketData(contract_id) => {
                write!(formatter, "missing market data for {contract_id}")
            }
            Self::Portfolio(error) => write!(formatter, "portfolio: {error}"),
            Self::PositionSizeExceeded { ratio, max_ratio } => {
                write!(
                    formatter,
                    "position size exceeded: estimated {ratio}, maximum {max_ratio}"
                )
            }
            Self::RationaleTooShort { length, min_length } => {
                write!(
                    formatter,
                    "rationale too short: {length} characters, minimum {min_length}"
                )
            }
            Self::RiskAssessmentTooShort { length, min_length } => {
                write!(
                    formatter,
                    "risk assessment too short: {length} characters, minimum {min_length}"
                )
            }
            Self::Secret(error) => write!(formatter, "secret: {error}"),
            Self::Store(error) => write!(formatter, "store: {error}"),
            Self::TransientJob(error) => {
                write!(formatter, "transient job: {error}")
            }
        }
    }
}

impl From<AiClientError> for Error {
    fn from(error: AiClientError) -> Self {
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

impl From<rust_decimal::Error> for Error {
    fn from(error: rust_decimal::Error) -> Self {
        Self::Decimal(error)
    }
}

impl From<PermanentJobProcessorError> for Error {
    fn from(error: PermanentJobProcessorError) -> Self {
        Self::PermanentJobProcessor(error)
    }
}

impl From<PortfolioError> for Error {
    fn from(error: PortfolioError) -> Self {
        Self::Portfolio(error)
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

impl From<TransientJobError> for Error {
    fn from(error: TransientJobError) -> Self {
        Self::TransientJob(error)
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
                min_ratio: Decimal::new(50, 2),
            }
            .to_string(),
            "insufficient cash reserve: ratio 0.03, minimum 0.50",
        );
    }

    #[test]
    fn display_missing_market_data() {
        assert_eq!(
            Error::MissingMarketData("0".into()).to_string(),
            "missing market data for 0",
        );
    }

    #[test]
    fn display_rationale_too_short() {
        assert_eq!(
            Error::RationaleTooShort {
                length: 10,
                min_length: 50,
            }
            .to_string(),
            "rationale too short: 10 characters, minimum 50",
        );
    }

    #[test]
    fn display_risk_assessment_too_short() {
        assert_eq!(
            Error::RiskAssessmentTooShort {
                length: 10,
                min_length: 50,
            }
            .to_string(),
            "risk assessment too short: 10 characters, minimum 50",
        );
    }

    #[test]
    fn display_position_size_exceeded() {
        assert_eq!(
            Error::PositionSizeExceeded {
                ratio: Decimal::new(3, 2),
                max_ratio: Decimal::new(1, 2),
            }
            .to_string(),
            "position size exceeded: estimated 0.03, maximum 0.01",
        );
    }

    #[test]
    fn display_decimal() {
        assert_eq!(
            Error::Decimal(rust_decimal::Error::ConversionTo("f64".into())).to_string(),
            "Error while converting to f64",
        );
    }

    #[test]
    fn convert_decimal_error() {
        let error: Error = rust_decimal::Error::ConversionTo("f64".into()).into();

        assert_eq!(error.to_string(), "Error while converting to f64");
    }

    #[test]
    fn convert_ai_client_error() {
        let error: Error = AiClientError::new("timeout").into();

        assert_eq!(error.to_string(), "AI: timeout");
    }

    #[test]
    fn display_permanent_job_completed() {
        assert_eq!(
            Error::PermanentJobProcessor(PermanentJobProcessorError::Completed).to_string(),
            "permanent job: job completed unexpectedly",
        );
    }

    #[test]
    fn display_permanent_job_panic() {
        assert_eq!(
            Error::PermanentJobProcessor(PermanentJobProcessorError::Panic("test panic".into()))
                .to_string(),
            "permanent job: test panic",
        );
    }

    #[test]
    fn convert_permanent_job_error() {
        let error: Error = PermanentJobProcessorError::Completed.into();

        assert_eq!(
            error.to_string(),
            "permanent job: job completed unexpectedly",
        );
    }

    #[test]
    fn display_transient_job_panic() {
        assert_eq!(
            Error::TransientJob(TransientJobError::Panic("test panic".into())).to_string(),
            "transient job: test panic",
        );
    }

    #[test]
    fn convert_transient_job_error() {
        let error: Error = TransientJobError::Panic("test panic".into()).into();

        assert_eq!(error.to_string(), "transient job: test panic");
    }
}
