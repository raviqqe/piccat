//! Error types.

use crate::{AiClientError, TotalValueError, reporter::ReportError};
use pickat::ClientError;
use pickat_core::{CacheError, JobError, PortfolioError, SecretError, StoreError};
use rust_decimal::Decimal;

/// An error.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// An AI client error.
    #[error("AI: {0}")]
    Ai(#[from] AiClientError),
    /// A broker client error.
    #[error("broker: {0}")]
    Broker(#[from] ClientError),
    /// A cache error.
    #[error("cache: {0}")]
    Cache(#[from] CacheError),
    /// A decimal error.
    #[error(transparent)]
    Decimal(#[from] rust_decimal::Error),
    /// An insufficient cash reserve.
    #[error("insufficient cash reserve: ratio {ratio}, minimum {min_ratio}")]
    InsufficientCashReserve {
        /// A predicted ratio.
        ratio: Decimal,
        /// A minimum ratio.
        min_ratio: Decimal,
    },
    /// A job failure.
    #[error("job: {0}")]
    Job(#[from] JobError),
    /// Missing market data for a symbol.
    #[error("missing market data for {0}")]
    MissingMarketData(String),
    /// A portfolio error.
    #[error("portfolio: {0}")]
    Portfolio(#[from] PortfolioError),
    /// A position size exceeding the maximum.
    #[error("position size exceeded: estimated {ratio}, maximum {max_ratio}")]
    PositionSizeExceeded {
        /// A predicted ratio.
        ratio: Decimal,
        /// A maximum ratio.
        max_ratio: Decimal,
    },
    /// A rationale that is too short.
    #[error("rationale too short: {length} characters, minimum {min_length}")]
    RationaleTooShort {
        /// An actual length.
        length: usize,
        /// A minimum length.
        min_length: usize,
    },
    /// A report error.
    #[error("report: {0}")]
    Report(#[from] ReportError),
    /// A risk assessment that is too short.
    #[error("risk assessment too short: {length} characters, minimum {min_length}")]
    RiskAssessmentTooShort {
        /// An actual length.
        length: usize,
        /// A minimum length.
        min_length: usize,
    },
    /// A secret store error.
    #[error("secret: {0}")]
    Secret(#[from] SecretError),
    /// A trade store error.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// A total value calculation error.
    #[error("total value: {0}")]
    TotalValue(#[from] TotalValueError),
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
    fn display_job_completed() {
        assert_eq!(
            Error::Job(JobError::Completed).to_string(),
            "job: job completed unexpectedly",
        );
    }

    #[test]
    fn display_job_join() {
        assert_eq!(
            Error::Job(JobError::Join("test panic".into())).to_string(),
            "job: test panic",
        );
    }

    #[test]
    fn convert_job_error() {
        let error: Error = JobError::Completed.into();

        assert_eq!(error.to_string(), "job: job completed unexpectedly");
    }

    #[test]
    fn display_report() {
        assert_eq!(
            Error::Report(ReportError::Client(crate::ReportClientError::new(
                "throttled"
            )))
            .to_string(),
            "report: client: throttled",
        );
    }

    #[test]
    fn convert_report_error() {
        let error: Error = ReportError::Client(crate::ReportClientError::new("throttled")).into();

        assert_eq!(error.to_string(), "report: client: throttled");
    }

    #[test]
    fn display_portfolio() {
        assert_eq!(
            Error::Portfolio(PortfolioError::PositionCurrencyMissing(
                pickat_core::ContractId::new(42)
            ))
            .to_string(),
            "portfolio: currency missing for position: 42",
        );
    }

    #[test]
    fn display_total_value() {
        assert_eq!(
            Error::TotalValue(TotalValueError::Portfolio(
                PortfolioError::PositionCurrencyMissing(pickat_core::ContractId::new(42)),
            ))
            .to_string(),
            "total value: portfolio: currency missing for position: 42",
        );
    }
}
