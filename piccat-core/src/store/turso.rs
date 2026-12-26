//! Turso utilities.

use super::StoreError;
use core::time::Duration;
use jiff::{Timestamp, civil::DateTime, tz::Offset};
use turso::{Connection, Database, Row, Value};

const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

/// Connects to a database, waiting for locks held by other connections.
pub fn connect(database: &Database) -> Result<Connection, StoreError> {
    let connection = database.connect()?;

    connection.busy_timeout(BUSY_TIMEOUT)?;

    Ok(connection)
}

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

/// Formats a UTC timestamp at whole-second precision for storage.
pub fn format_timestamp(time: Timestamp) -> String {
    time.strftime("%F %T").to_string()
}

/// Parses a stored timestamp as UTC.
pub fn parse_timestamp(value: &str) -> Result<Timestamp, StoreError> {
    DateTime::strptime("%F %T", value)
        .and_then(|time| Offset::UTC.to_timestamp(time))
        .map_err(|error| StoreError::new(format!("invalid timestamp: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::pin::pin;
    use futures::poll;
    use turso::Builder;

    #[tokio::test]
    async fn wait_for_locked_database() {
        const STATEMENT: &str = "insert into foo (bar) values (?1)";

        let database = Builder::new_local(":memory:").build().await.unwrap();
        let mut connection = connect(&database).unwrap();

        connection
            .execute("create table foo (bar text)", ())
            .await
            .unwrap();

        let transaction = connection.transaction().await.unwrap();

        transaction.execute(STATEMENT, ["baz"]).await.unwrap();

        let connection = connect(&database).unwrap();
        let mut write = pin!(connection.execute(STATEMENT, ["qux"]));

        for _ in 0..100 {
            assert!(poll!(&mut write).is_pending());
        }

        transaction.commit().await.unwrap();

        assert_eq!(write.await.unwrap(), 1);
    }

    #[test]
    fn store_whole_seconds_in_utc() {
        assert_eq!(
            format_timestamp("2025-01-15T08:00:00.999999999-08:00".parse().unwrap()),
            "2025-01-15 16:00:00",
        );
    }

    #[test]
    fn parse_stored_timestamp() {
        assert_eq!(
            parse_timestamp("1969-12-31 23:59:59").unwrap(),
            Timestamp::constant(-1, 0),
        );
    }

    #[test]
    fn reject_invalid_timestamp() {
        assert!(parse_timestamp("2025-02-29 00:00:00").is_err());
    }
}
