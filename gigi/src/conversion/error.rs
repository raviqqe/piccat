//! A conversion error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    num::TryFromIntError,
};
use prost::UnknownEnumValue;

/// A conversion error.
#[derive(Debug, Eq, PartialEq)]
pub enum ConversionError {
    /// A missing field.
    MissingField(&'static str),
    /// An invalid decimal.
    InvalidDecimal(String),
    /// An invalid timestamp.
    InvalidTimestamp(String),
    /// An invalid UUID.
    InvalidUuid(String),
    /// An integer overflow.
    Overflow(TryFromIntError),
    /// An unknown enum tag.
    UnknownEnum(i32),
}

impl Display for ConversionError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::MissingField(name) => write!(formatter, "missing field: {name}"),
            Self::InvalidDecimal(value) => write!(formatter, "invalid decimal: {value}"),
            Self::InvalidTimestamp(value) => write!(formatter, "invalid timestamp: {value}"),
            Self::InvalidUuid(value) => write!(formatter, "invalid uuid: {value}"),
            Self::Overflow(error) => write!(formatter, "integer overflow: {error}"),
            Self::UnknownEnum(tag) => write!(formatter, "unknown enum tag: {tag}"),
        }
    }
}

impl Error for ConversionError {}

impl From<rust_decimal::Error> for ConversionError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::InvalidDecimal(error.to_string())
    }
}

impl From<TryFromIntError> for ConversionError {
    fn from(error: TryFromIntError) -> Self {
        Self::Overflow(error)
    }
}

impl From<uuid::Error> for ConversionError {
    fn from(error: uuid::Error) -> Self {
        Self::InvalidUuid(error.to_string())
    }
}

impl From<UnknownEnumValue> for ConversionError {
    fn from(value: UnknownEnumValue) -> Self {
        Self::UnknownEnum(value.0)
    }
}

impl From<ConversionError> for tonic::Status {
    fn from(error: ConversionError) -> Self {
        Self::invalid_argument(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_missing_field() {
        assert_eq!(
            ConversionError::MissingField("symbol").to_string(),
            "missing field: symbol",
        );
    }

    #[test]
    fn display_invalid_decimal() {
        assert_eq!(
            ConversionError::InvalidDecimal("abc".into()).to_string(),
            "invalid decimal: abc",
        );
    }

    #[test]
    fn display_invalid_timestamp() {
        assert_eq!(
            ConversionError::InvalidTimestamp("bad".into()).to_string(),
            "invalid timestamp: bad",
        );
    }

    #[test]
    fn display_invalid_uuid() {
        assert_eq!(
            ConversionError::InvalidUuid("bad".into()).to_string(),
            "invalid uuid: bad",
        );
    }

    #[test]
    fn display_unknown_enum() {
        assert_eq!(
            ConversionError::UnknownEnum(99).to_string(),
            "unknown enum tag: 99",
        );
    }

    #[test]
    fn map_to_invalid_argument_status() {
        let status: tonic::Status = ConversionError::MissingField("symbol").into();

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }
}
