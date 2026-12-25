//! Turso migrations.

use piccat_core::StoreError;
#[cfg(test)]
use turso::Builder;
use turso::Database;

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
    use piccat_core::store::turso::text_column;
    use tempfile::tempdir;

    async fn query_text(database: &Database, sql: &str) -> String {
        let row = database
            .connect()
            .unwrap()
            .query(sql, ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap();

        text_column(&row, 0).unwrap()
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
                "insert into contracts (symbol, currency, exchange, security_type) \
                 values ('AAPL', 'USD', 'SMART', 'stock')",
                (),
            )
            .await
            .unwrap();
        drop(database);

        let database = builder(path).build().await.unwrap();

        run_turso_migrations(&database).await.unwrap();

        assert_eq!(
            query_text(&database, "select symbol from contracts").await,
            "AAPL",
        );
    }

    #[tokio::test]
    async fn reject_database_without_security_types() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("piccat.db");
        let path = path.to_str().unwrap();
        let database = builder(path).build().await.unwrap();

        database
            .connect()
            .unwrap()
            .execute_batch(
                "create table contracts ( \
                     id integer primary key, \
                     symbol text not null, \
                     currency text not null, \
                     exchange text not null, \
                     unique (symbol, currency, exchange) \
                 ) strict; \
                 insert into contracts (symbol, currency, exchange) \
                 values ('AAPL', 'USD', 'SMART')",
            )
            .await
            .unwrap();
        drop(database);

        for _ in 0..2 {
            let database = builder(path).build().await.unwrap();

            assert_eq!(
                run_turso_migrations(&database)
                    .await
                    .unwrap_err()
                    .to_string(),
                "Parse error: Error: invalid expression in CREATE INDEX: security_type",
            );
            assert_eq!(
                query_text(&database, "select symbol from contracts").await,
                "AAPL",
            );
        }
    }

    #[tokio::test]
    async fn reject_contracts_with_invalid_terms() {
        let database = create_test_database().await;

        for (security_type, last_trading_day, strike, right, multiplier, trading_class) in [
            ("etf", "null", "null", "null", "null", "null"),
            ("stock", "'2026-12-18'", "null", "null", "null", "null"),
            ("stock", "null", "'300'", "null", "null", "null"),
            ("stock", "null", "null", "'call'", "null", "null"),
            ("stock", "null", "null", "null", "'100'", "null"),
            ("stock", "null", "null", "null", "null", "'AAPL'"),
            ("future", "null", "null", "null", "'50'", "'ES'"),
            ("future", "'2026-12-18'", "'300'", "null", "'50'", "'ES'"),
            ("future", "'2026-12-18'", "null", "'call'", "'50'", "'ES'"),
            ("future", "'2026-12-18'", "null", "null", "null", "'ES'"),
            ("future", "'2026-12-18'", "null", "null", "'50'", "null"),
            ("option", "null", "'300'", "'call'", "'100'", "'AAPL'"),
            (
                "option",
                "'2026-12-18'",
                "null",
                "'call'",
                "'100'",
                "'AAPL'",
            ),
            ("option", "'2026-12-18'", "'300'", "null", "'100'", "'AAPL'"),
            ("option", "'2026-12-18'", "'300'", "'C'", "'100'", "'AAPL'"),
            (
                "option",
                "'2026-12-18'",
                "'300'",
                "'call'",
                "null",
                "'AAPL'",
            ),
            ("option", "'2026-12-18'", "'300'", "'call'", "'100'", "null"),
        ] {
            let error = database
                .connect()
                .unwrap()
                .execute(
                    &format!(
                        "insert into contracts \
                         (symbol, currency, exchange, security_type, last_trading_day, strike, \
                          option_right, multiplier, trading_class) \
                         values ('AAPL', 'USD', 'SMART', '{security_type}', {last_trading_day}, {strike}, \
                                 {right}, {multiplier}, {trading_class})"
                    ),
                    (),
                )
                .await
                .unwrap_err()
                .to_string();

            assert!(
                error.contains("CHECK constraint failed"),
                "unexpected error: {error}",
            );
        }
    }
}
