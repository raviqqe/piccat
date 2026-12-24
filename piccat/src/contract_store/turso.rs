//! A Turso contract store.

use super::ContractStore;
use async_trait::async_trait;
use piccat_core::{
    ContractId, ContractValue,
    store::{
        StoreError,
        turso::{integer_column, text_column},
    },
};
use turso::{
    Database, Row, params_from_iter,
    transaction::{Transaction, TransactionBehavior},
};

/// A contract store by Turso.
pub struct TursoContractStore {
    database: Database,
}

impl TursoContractStore {
    /// Creates a store.
    pub const fn new(database: Database) -> Self {
        Self { database }
    }
}

#[async_trait]
impl ContractStore for TursoContractStore {
    async fn create(&self, value: &ContractValue) -> Result<ContractId, StoreError> {
        let mut connection = self.database.connect()?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        transaction
            .execute(
                "insert into contracts (symbol, currency, exchange) values (?1, ?2, ?3)",
                (
                    value.symbol().to_owned(),
                    value.currency().to_string(),
                    value.exchange().to_owned(),
                ),
            )
            .await?;

        let id = transaction.last_insert_rowid();

        transaction.commit().await?;

        Ok(ContractId::new(id as u32))
    }

    async fn get(&self, id: ContractId) -> Result<ContractValue, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select symbol, currency, exchange from contracts where id = ?1",
                [i64::from(id.value())],
            )
            .await?;

        value_from_row(
            &rows
                .next()
                .await?
                .ok_or_else(|| StoreError::new(format!("contract {id} not found")))?,
        )
    }

    async fn list(
        &self,
        ids: &[ContractId],
    ) -> Result<Vec<(ContractId, ContractValue)>, StoreError> {
        if ids.is_empty() {
            return Ok(vec![]);
        }

        let placeholders = (1..=ids.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut rows = self
            .database
            .connect()?
            .query(
                &format!(
                    "select symbol, currency, exchange, id from contracts \
                     where id in ({placeholders})"
                ),
                params_from_iter(
                    ids.iter()
                        .map(|id| i64::from(id.value()))
                        .collect::<Vec<_>>(),
                ),
            )
            .await?;

        let mut contracts = vec![];

        while let Some(row) = rows.next().await? {
            contracts.push((id_from_row(&row, 3)?, value_from_row(&row)?));
        }

        Ok(contracts)
    }

    async fn find(&self, value: &ContractValue) -> Result<Option<ContractId>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select id from contracts \
                 where symbol = ?1 and currency = ?2 and exchange = ?3",
                (
                    value.symbol().to_owned(),
                    value.currency().to_string(),
                    value.exchange().to_owned(),
                ),
            )
            .await?;

        rows.next()
            .await?
            .map(|row| id_from_row(&row, 0))
            .transpose()
    }
}

fn id_from_row(row: &Row, index: usize) -> Result<ContractId, StoreError> {
    Ok(ContractId::new(integer_column(row, index)? as u32))
}

fn value_from_row(row: &Row) -> Result<ContractValue, StoreError> {
    Ok(ContractValue::new(
        text_column(row, 0)?,
        text_column(row, 1)?.parse()?,
        text_column(row, 2)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::{super::test::contract_store_tests, *};
    use crate::store::turso::create_test_database;

    contract_store_tests!(TursoContractStore::new(create_test_database().await));
}
