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

    async fn list(&self, ids: &[ContractId]) -> Result<Vec<Contract>, StoreError> {
        Ok(sqlx::query(
            "select id, symbol, currency::text, exchange from contracts \
             where id = any($1)",
        )
        .bind(ids.iter().map(|id| id.value() as i32).collect::<Vec<_>>())
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(|row| {
            Ok(Contract::restore(
                ContractId::new(row.try_get::<i32, _>("id")? as u32),
                row.try_get::<String, _>("symbol")?,
                row.try_get::<String, _>("currency")?.parse()?,
                row.try_get::<String, _>("exchange")?,
            ))
        })
        .collect::<Result<_, StoreError>>()?)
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
    use super::{super::test::contract_store_tests, *};
    use crate::postgres_test::create_pool;

    contract_store_tests!(PostgresContractStore::new(create_pool().await));
}
