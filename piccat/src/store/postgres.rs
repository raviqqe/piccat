//! PostgreSQL migrations.

use deadpool_postgres::Pool;
use piccat_core::StoreError;

refinery::embed_migrations!("migrations/postgres");

/// Runs migrations.
pub async fn run_postgres_migrations(pool: &Pool) -> Result<(), StoreError> {
    piccat_core::store::postgres::run_migrations(pool, migrations::runner()).await
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{
        super::test::{INVALID_CONTRACT_TERMS, contract_insertion},
        *,
    };
    use crate::{PostgresContractStore, contract_store::ContractStore};
    use piccat_core::{
        ContractId, ContractValue, Currency, SecurityType, store::postgres::create_test_pool,
    };
    use refinery::Target;
    use tokio_postgres::error::SqlState;

    #[tokio::test]
    async fn migrate_contracts_without_security_types() {
        let pool = create_test_pool().await;

        piccat_core::store::postgres::run_migrations(
            &pool,
            migrations::runner().set_target(Target::Version(20_261_216_000_000)),
        )
        .await
        .unwrap();
        pool.get()
            .await
            .unwrap()
            .batch_execute(
                "insert into contracts (symbol, currency, exchange) values \
                 ('AAPL', 'USD', 'SMART'), \
                 ('SAP', 'EUR', 'IBIS'); \
                 insert into orders (account, contract_id, buy, quantity, time_in_force) values \
                 ('00000000-0000-0000-0000-000000000001', 2, true, 5, 'day'); \
                 insert into subscriptions (contract_id, kind, subscribed_at) values \
                 (1, 'market_data', now()); \
                 insert into bars \
                 (contract_id, interval, opened_at, open, high, low, close, volume, trade_count, \
                  vwap) \
                 values (2, '1 minute', now(), 100, 100, 100, 100, 10, 1, 100); \
                 insert into price_ticks (contract_id, type, value, created_at) values \
                 (1, 'last', 100, now()); \
                 insert into size_ticks (contract_id, type, value, created_at) values \
                 (2, 'last', 10, now()); \
                 insert into news_articles \
                 (id, contract_id, provider, headline, body, published_at, created_at) values \
                 ('00000000-0000-0000-0000-000000000002', 1, 'foo', 'bar', 'baz', now(), now());",
            )
            .await
            .unwrap();

        run_postgres_migrations(&pool).await.unwrap();

        let store = PostgresContractStore::new(pool.clone());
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

        assert_eq!(store.get(ContractId::new(1)).await.unwrap(), apple);
        assert_eq!(store.get(ContractId::new(2)).await.unwrap(), sap);
        assert_eq!(store.find(&apple).await.unwrap(), Some(ContractId::new(1)));
        assert_eq!(store.find(&sap).await.unwrap(), Some(ContractId::new(2)));

        let client = pool.get().await.unwrap();

        for (table, contract_id) in [
            ("bars", 2),
            ("news_articles", 1),
            ("orders", 2),
            ("price_ticks", 1),
            ("size_ticks", 2),
            ("subscriptions", 1),
        ] {
            assert_eq!(
                client
                    .query_one(&format!("select contract_id from {table}"), &[])
                    .await
                    .unwrap()
                    .get::<_, i32>(0),
                contract_id,
            );
        }
    }

    #[tokio::test]
    async fn reject_contracts_with_invalid_terms() {
        let pool = create_test_pool().await;

        run_postgres_migrations(&pool).await.unwrap();

        let client = pool.get().await.unwrap();

        for terms in INVALID_CONTRACT_TERMS {
            let error = client
                .execute(&contract_insertion(terms), &[])
                .await
                .unwrap_err();

            assert!(
                matches!(
                    error.code(),
                    Some(&SqlState::CHECK_VIOLATION | &SqlState::INVALID_TEXT_REPRESENTATION),
                ),
                "{terms}: {error:?}",
            );
        }
    }
}
