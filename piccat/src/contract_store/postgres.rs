//! A PostgreSQL contract store.

use super::ContractStore;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use piccat_core::{ContractId, ContractValue, store::StoreError};
use tokio_postgres::Row;

/// A contract store by PostgreSQL.
pub struct PostgresContractStore {
    pool: Pool,
}

impl PostgresContractStore {
    /// Creates a store.
    pub const fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl ContractStore for PostgresContractStore {
    async fn create(&self, value: &ContractValue) -> Result<ContractId, StoreError> {
        let client = self.pool.get().await?;
        let row = client
            .query_one(
                &client
                    .prepare_cached(
                        "insert into contracts (symbol, currency, exchange) \
                         values ($1, $2::text::currency, $3) \
                         returning id",
                    )
                    .await?,
                &[
                    &value.symbol(),
                    &value.currency().to_string(),
                    &value.exchange(),
                ],
            )
            .await?;

        id_from_row(&row)
    }

    async fn get(&self, id: ContractId) -> Result<ContractValue, StoreError> {
        let client = self.pool.get().await?;
        let row = client
            .query_opt(
                &client
                    .prepare_cached(
                        "select id, symbol, currency::text, exchange from contracts where id = $1",
                    )
                    .await?,
                &[&(id.value() as i32)],
            )
            .await?
            .ok_or_else(|| StoreError::new(format!("contract {id} not found")))?;

        value_from_row(&row)
    }

    async fn list(
        &self,
        ids: &[ContractId],
    ) -> Result<Vec<(ContractId, ContractValue)>, StoreError> {
        let client = self.pool.get().await?;

        Ok(client
            .query(
                &client
                    .prepare_cached(
                        "select id, symbol, currency::text, exchange from contracts \
                         where id = any($1)",
                    )
                    .await?,
                &[&ids.iter().map(|id| id.value() as i32).collect::<Vec<_>>()],
            )
            .await?
            .iter()
            .map(|row| Ok((id_from_row(row)?, value_from_row(row)?)))
            .collect::<Result<_, StoreError>>()?)
    }

    async fn find(&self, value: &ContractValue) -> Result<Option<ContractId>, StoreError> {
        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select id from contracts \
                         where symbol = $1 and currency = $2::text::currency and exchange = $3",
                    )
                    .await?,
                &[
                    &value.symbol(),
                    &value.currency().to_string(),
                    &value.exchange(),
                ],
            )
            .await?
            .map(|row| id_from_row(&row))
            .transpose()
    }
}

fn id_from_row(row: &Row) -> Result<ContractId, StoreError> {
    Ok(ContractId::new(row.try_get::<_, i32>("id")? as u32))
}

fn value_from_row(row: &Row) -> Result<ContractValue, StoreError> {
    Ok(ContractValue::new(
        row.try_get("symbol")?,
        row.try_get::<_, String>("currency")?.parse()?,
        row.try_get("exchange")?,
    ))
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::contract_store_tests, *};
    use crate::postgres_test::create_pool;

    contract_store_tests!(PostgresContractStore::new(create_pool().await));
}
