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
    use super::*;
    use crate::{PostgresContractStore, contract_store::ContractStore};
    use piccat_core::{
        ContractId, ContractValue, Currency, SecurityType, store::postgres::create_test_pool,
    };
    use refinery::Target;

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
                 (1, 'market_data', now());",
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
        assert_eq!(store.create(&apple).await.unwrap(), ContractId::new(1));
        assert_eq!(store.create(&sap).await.unwrap(), ContractId::new(2));

        let row = pool
            .get()
            .await
            .unwrap()
            .query_one(
                "select (select contract_id from orders), (select contract_id from subscriptions)",
                &[],
            )
            .await
            .unwrap();

        assert_eq!(row.get::<_, i32>(0), 2);
        assert_eq!(row.get::<_, i32>(1), 1);
    }
}
