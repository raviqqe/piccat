//! Turso migrations.

use pickat_core::StoreError;
#[cfg(test)]
use turso::Builder;
use turso::Database;

const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/turso/20260508000000_create_memories.sql"),
    include_str!("../../migrations/turso/20260520000000_create_chat_groups.sql"),
    include_str!("../../migrations/turso/20260523000000_shard_memories_by_agent.sql"),
];

/// Runs migrations.
pub async fn run_turso_migrations(database: &Database) -> Result<(), StoreError> {
    let connection = database.connect()?;

    for sql in MIGRATIONS {
        connection.execute_batch(sql).await?;
    }

    Ok(())
}

#[cfg(test)]
fn builder(path: &str) -> Builder {
    Builder::new_local(path).experimental_custom_types(true)
}

/// Creates a test database.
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
