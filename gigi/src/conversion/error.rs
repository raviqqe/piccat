//! Conversion errors.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    num::TryFromIntError,
};
use prost::UnknownEnumValue;
use prost_types::DurationError;

/// A decode error.
#[derive(Debug, Eq, PartialEq)]
pub enum DecodeError {
    /// A missing field.
    MissingField(&'static str),
    /// An invalid decimal.
    InvalidDecimal(String),
    /// An invalid duration.
    InvalidDuration(String),
    /// An invalid timestamp.
    InvalidTimestamp(String),
    /// An invalid UUID.
    InvalidUuid(String),
    /// An integer overflow.
    Overflow(TryFromIntError),
    /// An unknown enum tag.
    UnknownEnum(i32),
}

impl Display for DecodeError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::MissingField(name) => write!(formatter, "missing field: {name}"),
            Self::InvalidDecimal(value) => write!(formatter, "invalid decimal: {value}"),
            Self::InvalidDuration(value) => write!(formatter, "invalid duration: {value}"),
            Self::InvalidTimestamp(value) => write!(formatter, "invalid timestamp: {value}"),
            Self::InvalidUuid(value) => write!(formatter, "invalid uuid: {value}"),
            Self::Overflow(error) => write!(formatter, "integer overflow: {error}"),
            Self::UnknownEnum(tag) => write!(formatter, "unknown enum tag: {tag}"),
        }
    }
}

impl Error for DecodeError {}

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

impl From<TryFromIntError> for DecodeError {
    fn from(error: TryFromIntError) -> Self {
        Self::Overflow(error)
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
#[derive(Debug, Eq, PartialEq)]
pub enum EncodeError {
    /// An invalid decimal.
    InvalidDecimal(String),
    /// An invalid duration.
    InvalidDuration(String),
    /// An invalid timestamp.
    InvalidTimestamp(String),
    /// An integer overflow.
    Overflow(TryFromIntError),
}

impl Display for EncodeError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::InvalidDecimal(value) => write!(formatter, "invalid decimal: {value}"),
            Self::InvalidDuration(value) => write!(formatter, "invalid duration: {value}"),
            Self::InvalidTimestamp(value) => write!(formatter, "invalid timestamp: {value}"),
            Self::Overflow(error) => write!(formatter, "integer overflow: {error}"),
        }
    }
}

impl Error for EncodeError {}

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

impl From<TryFromIntError> for EncodeError {
    fn from(error: TryFromIntError) -> Self {
        Self::Overflow(error)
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
