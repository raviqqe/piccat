//! A PostgreSQL contract store.

use super::ContractStore;
use crate::{Contract, ContractId, ContractValue, Currency, store::StoreError};
use async_trait::async_trait;
use sqlx::{PgPool, Row};

/// A contract store backed by PostgreSQL.
#[derive(Debug)]
pub struct PostgresContractStore {
    pool: PgPool,
}

impl PostgresContractStore {
    /// Creates a store.
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl ContractStore for PostgresContractStore {
    async fn create(&self, value: &ContractValue) -> Result<Contract, StoreError> {
        let row = sqlx::query(
            "insert into contracts (symbol, currency, exchange) \
             values ($1, $2::currency, $3) \
             returning id",
        )
        .bind(value.symbol())
        .bind(value.currency().to_string())
        .bind(value.exchange())
        .fetch_one(&self.pool)
        .await?;

        Ok(Contract::restore(
            ContractId::new(row.try_get::<i32, _>("id")? as u32),
            value.symbol().into(),
            value.currency(),
            value.exchange().into(),
        ))
    }

    async fn get(&self, id: ContractId) -> Result<Contract, StoreError> {
        let row =
            sqlx::query("select id, symbol, currency::text, exchange from contracts where id = $1")
                .bind(id.value() as i32)
                .fetch_optional(&self.pool)
                .await?
                .ok_or_else(|| StoreError::new(format!("contract {id} not found")))?;

        Ok(Contract::restore(
            ContractId::new(row.try_get::<i32, _>("id")? as u32),
            row.try_get::<String, _>("symbol")?,
            row.try_get::<String, _>("currency")?.parse()?,
            row.try_get::<String, _>("exchange")?,
        ))
    }

    async fn find(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: &str,
    ) -> Result<Option<Contract>, StoreError> {
        sqlx::query(
            "select id, symbol, currency::text, exchange from contracts \
             where symbol = $1 and currency = $2::currency and exchange = $3",
        )
        .bind(symbol)
        .bind(currency.to_string())
        .bind(exchange)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| {
            Ok(Contract::restore(
                ContractId::new(row.try_get::<i32, _>("id")? as u32),
                row.try_get::<String, _>("symbol")?,
                row.try_get::<String, _>("currency")?.parse()?,
                row.try_get::<String, _>("exchange")?,
            ))
        })
        .transpose()
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::*;
    use crate::ContractValue;
    use uuid::Uuid;

    async fn create_pool() -> PgPool {
        let pool = PgPool::connect(&std::env::var("POSTGRES_URL").unwrap())
            .await
            .unwrap();
        sqlx::migrate!("migrations/postgres")
            .run(&pool)
            .await
            .unwrap();
        pool
    }

    fn unique_symbol() -> String {
        Uuid::now_v7().simple().to_string().to_uppercase()
    }

    #[tokio::test]
    async fn create() {
        let store = PostgresContractStore::new(create_pool().await);
        let symbol = unique_symbol();

        let contract = store
            .create(&ContractValue::new(
                symbol.clone(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        assert!(contract.id().value() > 0);
        assert_eq!(contract.symbol(), symbol);
        assert_eq!(contract.currency(), Currency::Usd);
        assert_eq!(contract.exchange(), "SMART");
    }

    #[tokio::test]
    async fn get() {
        let store = PostgresContractStore::new(create_pool().await);
        let created = store
            .create(&ContractValue::new(
                unique_symbol(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        assert_eq!(store.get(created.id()).await.unwrap(), created);
    }

    #[tokio::test]
    async fn get_nonexistent() {
        let store = PostgresContractStore::new(create_pool().await);

        assert!(store.get(ContractId::new(u32::MAX)).await.is_err());
    }

    #[tokio::test]
    async fn find() {
        let store = PostgresContractStore::new(create_pool().await);
        let symbol = unique_symbol();
        let created = store
            .create(&ContractValue::new(
                symbol.clone(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        assert_eq!(
            store
                .find(&symbol, Currency::Usd, "SMART")
                .await
                .unwrap()
                .unwrap(),
            created,
        );
    }

    #[tokio::test]
    async fn find_nonexistent() {
        let store = PostgresContractStore::new(create_pool().await);

        assert!(
            store
                .find(&unique_symbol(), Currency::Usd, "SMART")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn distinguish_by_currency() {
        let store = PostgresContractStore::new(create_pool().await);
        let symbol = unique_symbol();

        let usd = store
            .create(&ContractValue::new(
                symbol.clone(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();
        let eur = store
            .create(&ContractValue::new(
                symbol.clone(),
                Currency::Eur,
                "SMART".into(),
            ))
            .await
            .unwrap();

        assert_eq!(
            store
                .find(&symbol, Currency::Usd, "SMART")
                .await
                .unwrap()
                .unwrap(),
            usd,
        );
        assert_eq!(
            store
                .find(&symbol, Currency::Eur, "SMART")
                .await
                .unwrap()
                .unwrap(),
            eur,
        );
    }
}
