//! Turso database helpers.

use super::StoreError;
use chrono::{DateTime, NaiveDateTime, Utc};
use turso::{Row, Value};

/// Reads a text value from a column.
pub fn text_column(row: &Row, index: usize) -> Result<String, StoreError> {
    match row.get_value(index)? {
        Value::Text(value) => Ok(value),
        other => Err(StoreError::new(format!(
            "expected text at column {index}, got {other:?}"
        ))),
    }
}

/// Reads an integer value from a column.
pub fn integer_column(row: &Row, index: usize) -> Result<i64, StoreError> {
    match row.get_value(index)? {
        Value::Integer(value) => Ok(value),
        other => Err(StoreError::new(format!(
            "expected integer at column {index}, got {other:?}"
        ))),
    }
}

/// Reads an optional text value from a column.
pub fn optional_text_column(row: &Row, index: usize) -> Result<Option<String>, StoreError> {
    match row.get_value(index)? {
        Value::Null => Ok(None),
        Value::Text(value) => Ok(Some(value)),
        other => Err(StoreError::new(format!(
            "expected text or null at column {index}, got {other:?}"
        ))),
    }
}

/// Formats a timestamp for storage.
pub fn format_timestamp(time: DateTime<Utc>) -> String {
    time.format("%Y-%m-%d %H:%M:%S").to_string()
}

/// Parses a stored timestamp.
pub fn parse_timestamp(value: &str) -> Result<DateTime<Utc>, StoreError> {
    NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S")
        .map(|naive| naive.and_utc())
        .map_err(|error| StoreError::new(format!("invalid timestamp: {error}")))
}
