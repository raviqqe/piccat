//! Turso migrations.

use piccat_core::StoreError;
#[cfg(test)]
use turso::Builder;
use turso::Database;

const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/turso/20260508000000_create_memories.sql"),
    include_str!("../../migrations/turso/20260520000000_create_chat_groups.sql"),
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
    use tempfile::tempdir;
    use turso::Value;

    #[tokio::test]
    async fn run_migrations_on_fresh_database() {
        let database = builder(":memory:").build().await.unwrap();

        run_turso_migrations(&database).await.unwrap();
    }

    #[tokio::test]
    async fn run_migrations_on_reopened_database() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("piccat_agent.db");
        let path = path.to_str().unwrap();
        let database = builder(path).build().await.unwrap();

        run_turso_migrations(&database).await.unwrap();
        database
            .connect()
            .unwrap()
            .execute(
                "insert into memories (id, agent, key, value, created_at) \
                 values ('1', 'alpha', 'edge', 'note', '2026-01-01 00:00:00')",
                (),
            )
            .await
            .unwrap();
        drop(database);

        let database = builder(path).build().await.unwrap();

        run_turso_migrations(&database).await.unwrap();

        assert_eq!(
            database
                .connect()
                .unwrap()
                .query("select value from memories", ())
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get_value(0)
                .unwrap(),
            Value::Text("note".into()),
        );
    }

    #[tokio::test]
    async fn create_in_memory_test_database() {
        create_test_database().await;
    }
}
