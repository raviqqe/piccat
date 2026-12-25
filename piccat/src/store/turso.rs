//! Turso utilities.

use core::time::Duration;
use piccat_core::StoreError;
#[cfg(test)]
use turso::Builder;
use turso::{Connection, Database};

const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/turso/20250101000000_create_contracts.sql"),
    include_str!("../../migrations/turso/20250101000001_create_orders.sql"),
    include_str!("../../migrations/turso/20250101000002_create_price_ticks.sql"),
    include_str!("../../migrations/turso/20250101000003_create_size_ticks.sql"),
    include_str!("../../migrations/turso/20250101000004_create_limit_orders.sql"),
    include_str!("../../migrations/turso/20250101000005_create_order_fulfillments.sql"),
    include_str!("../../migrations/turso/20250101000006_create_order_actions.sql"),
    include_str!("../../migrations/turso/20260424000000_create_external_orders.sql"),
    include_str!("../../migrations/turso/20260517000000_create_news_articles.sql"),
    include_str!("../../migrations/turso/20260522000000_create_bars.sql"),
    include_str!("../../migrations/turso/20260602000001_create_accounts.sql"),
    include_str!("../../migrations/turso/20260605000000_create_subscriptions.sql"),
];

/// Connects to a database, waiting for locks held by other connections.
pub fn connect(database: &Database) -> Result<Connection, StoreError> {
    let connection = database.connect()?;

    connection.busy_timeout(BUSY_TIMEOUT)?;

    Ok(connection)
}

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
    use core::pin::pin;
    use futures::poll;
    use tempfile::tempdir;
    use turso::Value;

    #[tokio::test]
    async fn wait_for_locked_database() {
        const STATEMENT: &str = "insert into contracts (symbol, currency, exchange) \
                                 values (?1, 'USD', 'SMART')";

        let database = create_test_database().await;
        let mut connection = connect(&database).unwrap();
        let transaction = connection.transaction().await.unwrap();

        transaction.execute(STATEMENT, ["AAPL"]).await.unwrap();

        let connection = connect(&database).unwrap();
        let mut write = pin!(connection.execute(STATEMENT, ["MSFT"]));

        for _ in 0..100 {
            assert!(poll!(&mut write).is_pending());
        }

        transaction.commit().await.unwrap();

        assert_eq!(write.await.unwrap(), 1);
    }

    #[tokio::test]
    async fn run_migrations_on_reopened_database() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("piccat.db");
        let path = path.to_str().unwrap();
        let database = builder(path).build().await.unwrap();

        run_turso_migrations(&database).await.unwrap();
        database
            .connect()
            .unwrap()
            .execute(
                "insert into contracts (symbol, currency, exchange) \
                 values ('AAPL', 'USD', 'SMART')",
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
                .query("select symbol from contracts", ())
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get_value(0)
                .unwrap(),
            Value::Text("AAPL".into()),
        );
    }
}
