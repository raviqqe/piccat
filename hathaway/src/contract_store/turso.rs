//! A Turso contract store.

use super::ContractStore;
use crate::{
    Contract, ContractId, ContractValue,
    store::{
        StoreError,
        turso::{integer_column, text_column},
    },
};
use async_trait::async_trait;
use turso::{
    Database, Row, params_from_iter,
    transaction::{Transaction, TransactionBehavior},
};

/// A contract store backed by Turso.
#[derive(Clone, Debug)]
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
    async fn create(&self, value: &ContractValue) -> Result<Contract, StoreError> {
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

        Ok(Contract::restore(
            ContractId::new(id as u32),
            value.symbol().into(),
            value.currency(),
            value.exchange().into(),
        ))
    }

    async fn get(&self, id: ContractId) -> Result<Contract, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select id, symbol, currency, exchange from contracts where id = ?1",
                [i64::from(id.value())],
            )
            .await?;

        contract_from_row(
            &rows
                .next()
                .await?
                .ok_or_else(|| StoreError::new(format!("contract {id} not found")))?,
        )
    }

    async fn list(&self, ids: &[ContractId]) -> Result<Vec<Contract>, StoreError> {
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
                    "select id, symbol, currency, exchange from contracts \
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
            contracts.push(contract_from_row(&row)?);
        }

        Ok(contracts)
    }

    async fn find(&self, value: &ContractValue) -> Result<Option<Contract>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select id, symbol, currency, exchange from contracts \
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
            .map(|row| contract_from_row(&row))
            .transpose()
    }
}

fn contract_from_row(row: &Row) -> Result<Contract, StoreError> {
    Ok(Contract::restore(
        ContractId::new(integer_column(row, 0)? as u32),
        text_column(row, 1)?,
        text_column(row, 2)?.parse()?,
        text_column(row, 3)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::{super::test::contract_store_tests, *};
    use crate::store::turso::create_test_database;

    contract_store_tests!(TursoContractStore::new(create_test_database().await));
}
