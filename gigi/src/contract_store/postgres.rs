//! A PostgreSQL contract store.

use super::ContractStore;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use pickat_core::{Contract, ContractId, ContractValue, store::StoreError};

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
    async fn create(&self, value: &ContractValue) -> Result<Contract, StoreError> {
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

        Ok(Contract::restore(
            ContractId::new(row.try_get::<_, i32>("id")? as u32),
            value.symbol().into(),
            value.currency(),
            value.exchange().into(),
        ))
    }

    async fn get(&self, id: ContractId) -> Result<Contract, StoreError> {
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

        Ok(Contract::restore(
            ContractId::new(row.try_get::<_, i32>("id")? as u32),
            row.try_get::<_, String>("symbol")?,
            row.try_get::<_, String>("currency")?.parse()?,
            row.try_get::<_, String>("exchange")?,
        ))
    }

    async fn list(&self, ids: &[ContractId]) -> Result<Vec<Contract>, StoreError> {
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
            .map(|row| {
                Ok(Contract::restore(
                    ContractId::new(row.try_get::<_, i32>("id")? as u32),
                    row.try_get::<_, String>("symbol")?,
                    row.try_get::<_, String>("currency")?.parse()?,
                    row.try_get::<_, String>("exchange")?,
                ))
            })
            .collect::<Result<_, StoreError>>()?)
    }

    async fn find(&self, value: &ContractValue) -> Result<Option<Contract>, StoreError> {
        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select id, symbol, currency::text, exchange from contracts \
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
            .map(|row| {
                Ok(Contract::restore(
                    ContractId::new(row.try_get::<_, i32>("id")? as u32),
                    row.try_get::<_, String>("symbol")?,
                    row.try_get::<_, String>("currency")?.parse()?,
                    row.try_get::<_, String>("exchange")?,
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
