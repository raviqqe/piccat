//! A Turso contract store.

use super::ContractStore;
use crate::{
    Contract, ContractId, ContractValue, Currency,
    store::{
        StoreError,
        turso::{integer_column, text_column},
    },
};
use async_trait::async_trait;
use turso::{
    Database, Row,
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
        let connection = self.database.connect()?;
        let mut rows = connection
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

    async fn find(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: &str,
    ) -> Result<Option<Contract>, StoreError> {
        let connection = self.database.connect()?;
        let mut rows = connection
            .query(
                "select id, symbol, currency, exchange from contracts \
                 where symbol = ?1 and currency = ?2 and exchange = ?3",
                (symbol.to_owned(), currency.to_string(), exchange.to_owned()),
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
    use super::*;
    use crate::store::turso::create_test_database;

    #[tokio::test]
    async fn create_and_find() {
        let store = TursoContractStore::new(create_test_database().await);

        store
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        let found = store
            .find("AAPL", Currency::Usd, "SMART")
            .await
            .unwrap()
            .unwrap();

        assert_eq!(found.symbol(), "AAPL");
        assert_eq!(found.currency(), Currency::Usd);
        assert_eq!(found.exchange(), "SMART");
    }

    #[tokio::test]
    async fn assign_increasing_ids() {
        let store = TursoContractStore::new(create_test_database().await);

        let first = store
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();
        let second = store
            .create(&ContractValue::new(
                "MSFT".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        assert!(first.id().value() > 0);
        assert!(second.id().value() > first.id().value());
    }

    #[tokio::test]
    async fn get_by_id() {
        let store = TursoContractStore::new(create_test_database().await);
        let created = store
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        assert_eq!(store.get(created.id()).await.unwrap(), created);
    }

    #[tokio::test]
    async fn fail_to_get_unknown_id() {
        let store = TursoContractStore::new(create_test_database().await);

        assert!(store.get(ContractId::new(u32::MAX)).await.is_err());
    }

    #[tokio::test]
    async fn return_none_for_unknown_symbol() {
        let store = TursoContractStore::new(create_test_database().await);

        assert!(
            store
                .find("AAPL", Currency::Usd, "SMART")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn distinguish_by_currency() {
        let store = TursoContractStore::new(create_test_database().await);

        let usd = store
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();
        let eur = store
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Eur,
                "SMART".into(),
            ))
            .await
            .unwrap();

        assert_eq!(
            store
                .find("AAPL", Currency::Usd, "SMART")
                .await
                .unwrap()
                .unwrap(),
            usd,
        );
        assert_eq!(
            store
                .find("AAPL", Currency::Eur, "SMART")
                .await
                .unwrap()
                .unwrap(),
            eur,
        );
    }
}
