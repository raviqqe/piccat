//! A PostgreSQL contract store.

use super::ContractStore;
use crate::{Contract, ContractId, trade_store::StoreError};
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
    async fn create(&self, contract: &Contract) -> Result<Contract, StoreError> {
        let row = sqlx::query(
            "insert into contracts (symbol, currency, exchange) \
             values ($1, $2::currency, $3) \
             returning id",
        )
        .bind(contract.symbol())
        .bind(contract.currency())
        .bind(contract.exchange())
        .fetch_one(&self.pool)
        .await?;

        Ok(Contract::restore(
            ContractId::new(row.try_get::<i32, _>("id")? as u32),
            contract.symbol().into(),
            contract.currency().into(),
            contract.exchange().into(),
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
            row.try_get::<String, _>("currency")?,
            row.try_get::<String, _>("exchange")?,
        ))
    }

    async fn find(
        &self,
        symbol: &str,
        currency: &str,
        exchange: &str,
    ) -> Result<Option<Contract>, StoreError> {
        sqlx::query(
            "select id, symbol, currency::text, exchange from contracts \
             where symbol = $1 and currency = $2::currency and exchange = $3",
        )
        .bind(symbol)
        .bind(currency)
        .bind(exchange)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| {
            Ok(Contract::restore(
                ContractId::new(row.try_get::<i32, _>("id")? as u32),
                row.try_get::<String, _>("symbol")?,
                row.try_get::<String, _>("currency")?,
                row.try_get::<String, _>("exchange")?,
            ))
        })
        .transpose()
    }
}
