//! Conversion errors.

use core::num::TryFromIntError;
use prost::UnknownEnumValue;
use prost_types::DurationError;
use thiserror::Error;

/// A decode error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum DecodeError {
    /// A missing field.
    #[error("missing field: {0}")]
    MissingField(&'static str),
    /// An invalid decimal.
    #[error("invalid decimal: {0}")]
    InvalidDecimal(String),
    /// An invalid duration.
    #[error("invalid duration: {0}")]
    InvalidDuration(String),
    /// An invalid timestamp.
    #[error("invalid timestamp: {0}")]
    InvalidTimestamp(String),
    /// An invalid UUID.
    #[error("invalid uuid: {0}")]
    InvalidUuid(String),
    /// An integer overflow.
    #[error("integer overflow: {0}")]
    Overflow(#[from] TryFromIntError),
    /// An unknown enum tag.
    #[error("unknown enum tag: {0}")]
    UnknownEnum(i32),
}

impl From<rust_decimal::Error> for DecodeError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::InvalidDecimal(error.to_string())
    }
}

impl From<DurationError> for DecodeError {
    fn from(error: DurationError) -> Self {
        Self::InvalidDuration(error.to_string())
    }
}

impl From<uuid::Error> for DecodeError {
    fn from(error: uuid::Error) -> Self {
        Self::InvalidUuid(error.to_string())
    }
}

impl From<UnknownEnumValue> for DecodeError {
    fn from(value: UnknownEnumValue) -> Self {
        Self::UnknownEnum(value.0)
    }
}

impl From<DecodeError> for tonic::Status {
    fn from(error: DecodeError) -> Self {
        Self::invalid_argument(error.to_string())
    }
}

/// An encode error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum EncodeError {
    /// An invalid decimal.
    #[error("invalid decimal: {0}")]
    InvalidDecimal(String),
    /// An invalid duration.
    #[error("invalid duration: {0}")]
    InvalidDuration(String),
    /// An invalid timestamp.
    #[error("invalid timestamp: {0}")]
    InvalidTimestamp(String),
    /// An integer overflow.
    #[error("integer overflow: {0}")]
    Overflow(#[from] TryFromIntError),
}

impl From<rust_decimal::Error> for EncodeError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::InvalidDecimal(error.to_string())
    }
}

impl From<DurationError> for EncodeError {
    fn from(error: DurationError) -> Self {
        Self::InvalidDuration(error.to_string())
    }
}

impl From<EncodeError> for tonic::Status {
    fn from(error: EncodeError) -> Self {
        Self::internal(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod decode {
        use super::*;

        #[test]
        fn display_missing_field() {
            assert_eq!(
                DecodeError::MissingField("symbol").to_string(),
                "missing field: symbol",
            );
        }

        #[test]
        fn display_invalid_decimal() {
            assert_eq!(
                DecodeError::InvalidDecimal("abc".into()).to_string(),
                "invalid decimal: abc",
            );
        }

        #[test]
        fn display_invalid_duration() {
            assert_eq!(
                DecodeError::InvalidDuration("bad".into()).to_string(),
                "invalid duration: bad",
            );
        }

        #[test]
        fn display_invalid_timestamp() {
            assert_eq!(
                DecodeError::InvalidTimestamp("bad".into()).to_string(),
                "invalid timestamp: bad",
            );
        }

        #[test]
        fn display_invalid_uuid() {
            assert_eq!(
                DecodeError::InvalidUuid("bad".into()).to_string(),
                "invalid uuid: bad",
            );
        }

        #[test]
        fn display_unknown_enum() {
            assert_eq!(
                DecodeError::UnknownEnum(99).to_string(),
                "unknown enum tag: 99",
            );
        }

        #[test]
        fn map_to_invalid_argument() {
            let status: tonic::Status = DecodeError::MissingField("symbol").into();

            assert_eq!(status.code(), tonic::Code::InvalidArgument);
        }

        #[test]
        fn preserve_message() {
            let status: tonic::Status = DecodeError::MissingField("symbol").into();

            assert_eq!(status.message(), "missing field: symbol");
        }

        #[test]
        fn convert_duration_error() {
            assert!(matches!(
                DecodeError::from(DurationError::OutOfRange),
                DecodeError::InvalidDuration(_),
            ));
        }
    }

    mod encode {
        use super::*;

        #[test]
        fn display_invalid_decimal() {
            assert_eq!(
                EncodeError::InvalidDecimal("abc".into()).to_string(),
                "invalid decimal: abc",
            );
        }

        #[test]
        fn display_invalid_duration() {
            assert_eq!(
                EncodeError::InvalidDuration("bad".into()).to_string(),
                "invalid duration: bad",
            );
        }

        #[test]
        fn display_invalid_timestamp() {
            assert_eq!(
                EncodeError::InvalidTimestamp("bad".into()).to_string(),
                "invalid timestamp: bad",
            );
        }

        #[test]
        fn map_to_internal() {
            let status: tonic::Status = EncodeError::InvalidDecimal("overflow".into()).into();

            assert_eq!(status.code(), tonic::Code::Internal);
        }

        #[test]
        fn preserve_message() {
            let status: tonic::Status = EncodeError::InvalidDecimal("overflow".into()).into();

            assert_eq!(status.message(), "invalid decimal: overflow");
        }

        #[test]
        fn convert_duration_error() {
            assert!(matches!(
                EncodeError::from(DurationError::OutOfRange),
                EncodeError::InvalidDuration(_),
            ));
        }
    }
}
