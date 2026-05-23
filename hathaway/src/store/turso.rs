//! Turso database helpers.

use super::StoreError;
use chrono::{DateTime, NaiveDateTime, Utc};
#[cfg(test)]
use turso::Builder;
use turso::{Database, Row, Value};

const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/turso/20250101000000_create_contracts.sql"),
    include_str!("../../migrations/turso/20250101000001_create_orders.sql"),
    include_str!("../../migrations/turso/20250101000002_create_price_ticks.sql"),
    include_str!("../../migrations/turso/20250101000003_create_size_ticks.sql"),
    include_str!("../../migrations/turso/20250101000004_create_limit_orders.sql"),
    include_str!("../../migrations/turso/20250101000005_create_order_fulfillments.sql"),
    include_str!("../../migrations/turso/20250101000006_create_order_actions.sql"),
    include_str!("../../migrations/turso/20260422000000_add_time_in_force_to_orders.sql"),
    include_str!("../../migrations/turso/20260424000000_create_external_orders.sql"),
    include_str!("../../migrations/turso/20260502000000_index_external_orders.sql"),
    include_str!("../../migrations/turso/20260504000000_add_quantity_to_order_fulfillments.sql"),
    include_str!("../../migrations/turso/20260508000000_create_memories.sql"),
    include_str!("../../migrations/turso/20260517000000_create_news_articles.sql"),
    include_str!("../../migrations/turso/20260518000000_add_contract_id_to_news_articles.sql"),
    include_str!("../../migrations/turso/20260520000000_create_chat_groups.sql"),
    include_str!("../../migrations/turso/20260522000000_create_bars.sql"),
    include_str!("../../migrations/turso/20260523000000_shard_memories_by_agent.sql"),
];

/// Applies all Turso migrations to a database.
pub async fn run_turso_migrations(database: &Database) -> Result<(), StoreError> {
    let connection = database.connect()?;

    for sql in MIGRATIONS {
        connection.execute_batch(sql).await?;
    }

    Ok(())
}

pub(crate) fn text_column(row: &Row, index: usize) -> Result<String, StoreError> {
    match row.get_value(index)? {
        Value::Text(value) => Ok(value),
        other => Err(StoreError::new(format!(
            "expected text at column {index}, got {other:?}"
        ))),
    }
}

pub(crate) fn integer_column(row: &Row, index: usize) -> Result<i64, StoreError> {
    match row.get_value(index)? {
        Value::Integer(value) => Ok(value),
        other => Err(StoreError::new(format!(
            "expected integer at column {index}, got {other:?}"
        ))),
    }
}

pub(crate) fn optional_text_column(row: &Row, index: usize) -> Result<Option<String>, StoreError> {
    match row.get_value(index)? {
        Value::Null => Ok(None),
        Value::Text(value) => Ok(Some(value)),
        other => Err(StoreError::new(format!(
            "expected text or null at column {index}, got {other:?}"
        ))),
    }
}

pub(crate) fn format_timestamp(time: DateTime<Utc>) -> String {
    time.format("%Y-%m-%d %H:%M:%S").to_string()
}

pub(crate) fn parse_timestamp(value: &str) -> Result<DateTime<Utc>, StoreError> {
    NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S")
        .map(|naive| naive.and_utc())
        .map_err(|error| StoreError::new(format!("invalid timestamp: {error}")))
}

#[cfg(test)]
fn builder(path: &str) -> Builder {
    Builder::new_local(path).experimental_custom_types(true)
}

#[cfg(test)]
pub async fn create_test_database() -> Database {
    let database = builder(":memory:").build().await.unwrap();

    run_turso_migrations(&database).await.unwrap();

    database
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn run_migrations_on_fresh_database() {
        let database = builder(":memory:").build().await.unwrap();

        run_turso_migrations(&database).await.unwrap();
    }

    #[tokio::test]
    async fn create_in_memory_test_database() {
        create_test_database().await;
    }
}
