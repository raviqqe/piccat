//! Turso migrations.

use piccat_core::StoreError;
#[cfg(test)]
use turso::Builder;
use turso::{Connection, Database};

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
const CONTRACT_SECURITY_TYPE_MIGRATION: &str =
    include_str!("../../migrations/turso/20261224000000_add_security_types_to_contracts.sql");

/// Runs migrations.
pub async fn run_turso_migrations(database: &Database) -> Result<(), StoreError> {
    let connection = database.connect()?;

    for sql in MIGRATIONS {
        connection.execute_batch(sql).await?;
    }

    // SQLite cannot change constraints in place, so this migration recreates the table and must run
    // only once.
    if !has_contract_security_type(&connection).await? {
        connection
            .execute_batch(CONTRACT_SECURITY_TYPE_MIGRATION)
            .await?;
    }

    Ok(())
}

async fn has_contract_security_type(connection: &Connection) -> Result<bool, StoreError> {
    Ok(connection
        .query(
            "select 1 from pragma_table_info('contracts') where name = 'security_type'",
            (),
        )
        .await?
        .next()
        .await?
        .is_some())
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
    use crate::{TursoContractStore, contract_store::ContractStore};
    use piccat_core::{
        ContractId, ContractValue, Currency, SecurityType, store::turso::text_column,
    };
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
    async fn migrate_contracts_without_security_types() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("piccat.db");
        let path = path.to_str().unwrap();
        let database = builder(path).build().await.unwrap();
        let connection = database.connect().unwrap();

        for sql in MIGRATIONS {
            connection.execute_batch(sql).await.unwrap();
        }

        connection
            .execute_batch(
                "insert into contracts (id, symbol, currency, exchange, created_at) values \
                 (3, 'AAPL', 'USD', 'SMART', '2026-01-02 03:04:05'), \
                 (7, 'SAP', 'EUR', 'IBIS', '2026-02-03 04:05:06'); \
                 insert into orders \
                 (id, account, contract_id, buy, quantity, time_in_force, created_at) values \
                 (x'00000000000000000000000000000001', null, 7, true, '5', 'day', \
                  '2026-02-03 04:05:06'); \
                 insert into subscriptions (contract_id, kind, subscribed_at) values \
                 (3, 'market_data', '2026-01-02 03:04:05')",
            )
            .await
            .unwrap();
        drop(connection);
        drop(database);

        for _ in 0..2 {
            let database = builder(path).build().await.unwrap();

            run_turso_migrations(&database).await.unwrap();

            let store = TursoContractStore::new(database.clone());
            let apple = ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
                SecurityType::Stock,
            );
            let sap = ContractValue::new(
                "SAP".into(),
                Currency::Eur,
                "IBIS".into(),
                SecurityType::Stock,
            );

            assert_eq!(store.get(ContractId::new(3)).await.unwrap(), apple);
            assert_eq!(store.get(ContractId::new(7)).await.unwrap(), sap);
            assert_eq!(store.create(&apple).await.unwrap(), ContractId::new(3));
            assert_eq!(store.create(&sap).await.unwrap(), ContractId::new(7));
            assert_eq!(
                query_text(&database, "select created_at from contracts where id = 3").await,
                "2026-01-02 03:04:05",
            );
            assert_eq!(
                query_text(
                    &database,
                    "select symbol from orders join contracts on contracts.id = contract_id",
                )
                .await,
                "SAP",
            );
            assert_eq!(
                query_text(
                    &database,
                    "select symbol from subscriptions join contracts on contracts.id = contract_id",
                )
                .await,
                "AAPL",
            );
        }
    }

    #[tokio::test]
    async fn assign_new_id_after_migration() {
        let database = builder(":memory:").build().await.unwrap();
        let connection = database.connect().unwrap();

        for sql in MIGRATIONS {
            connection.execute_batch(sql).await.unwrap();
        }

        connection
            .execute(
                "insert into contracts (id, symbol, currency, exchange) \
                 values (7, 'AAPL', 'USD', 'SMART')",
                (),
            )
            .await
            .unwrap();

        run_turso_migrations(&database).await.unwrap();

        assert_eq!(
            TursoContractStore::new(database)
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap(),
            ContractId::new(8),
        );
    }
}
