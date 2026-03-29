//! A PostgreSQL contract store.

use super::ContractStore;
use crate::{Contract, trade_store::StoreError};
use async_trait::async_trait;
use sqlx::{PgPool, Row};
use uuid::Uuid;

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
    async fn create(&self, contract: &Contract) -> Result<(), StoreError> {
        sqlx::query(
            "insert into contracts (id, symbol, currency, exchange) values ($1, $2, $3::currency, $4)",
        )
        .bind(contract.id())
        .bind(contract.symbol())
        .bind(contract.currency())
        .bind(contract.exchange())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get(&self, id: Uuid) -> Result<Contract, StoreError> {
        let row =
            sqlx::query("select id, symbol, currency::text, exchange from contracts where id = $1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?
                .ok_or_else(|| StoreError::new(format!("contract {id} not found")))?;

        Ok(Contract::restore(
            row.try_get::<Uuid, _>("id")?,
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
                row.try_get::<Uuid, _>("id")?,
                row.try_get::<String, _>("symbol")?,
                row.try_get::<String, _>("currency")?,
                row.try_get::<String, _>("exchange")?,
            ))
        })
        .transpose()
    }
}
