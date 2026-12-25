//! A Turso contract store.

use super::{ContractStore, invalid_security_type};
use async_trait::async_trait;
use jiff::civil::Date;
use piccat_core::{
    ContractId, ContractValue, SecurityType,
    store::{
        StoreError,
        turso::{integer_column, text_column},
    },
};
use rust_decimal::Decimal;
use turso::{
    Database, Row, Value, params_from_iter,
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
                "insert into contracts \
                 (symbol, currency, exchange, security_type, last_trading_day, strike, \
                  option_right, multiplier, trading_class) \
                 values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                value_parameters(value),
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
                "select id, symbol, currency, exchange, security_type, last_trading_day, strike, \
                 option_right, multiplier, trading_class \
                 from contracts \
                 where id = ?1",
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
                    "select id, symbol, currency, exchange, security_type, last_trading_day, strike, \
                     option_right, multiplier, trading_class \
                     from contracts \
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
            contracts.push((id_from_row(&row)?, value_from_row(&row)?));
        }

        Ok(contracts)
    }

    async fn find(&self, value: &ContractValue) -> Result<Option<ContractId>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select id from contracts \
                 where symbol = ?1 and currency = ?2 and exchange = ?3 \
                   and security_type = ?4 \
                   and last_trading_day is ?5 \
                   and strike is ?6 \
                   and option_right is ?7 \
                   and multiplier is ?8 \
                   and trading_class is ?9",
                value_parameters(value),
            )
            .await?;

        rows.next().await?.map(|row| id_from_row(&row)).transpose()
    }
}

fn value_parameters(value: &ContractValue) -> [Value; 9] {
    let security_type = value.security_type();

    [
        Some(value.symbol().to_owned()),
        Some(value.currency().to_string()),
        Some(value.exchange().to_owned()),
        Some(security_type.to_string()),
        security_type.last_trading_day().map(|day| day.to_string()),
        security_type.strike().map(format_decimal),
        security_type.right().map(|right| right.to_string()),
        security_type.multiplier().map(format_decimal),
        security_type.trading_class().map(ToOwned::to_owned),
    ]
    .map(Value::from)
}

// Equal decimals must have the same text for contracts to be found by them.
fn format_decimal(value: Decimal) -> String {
    value.normalize().to_string()
}

fn id_from_row(row: &Row) -> Result<ContractId, StoreError> {
    Ok(ContractId::new(integer_column(row, 0)? as u32))
}

fn value_from_row(row: &Row) -> Result<ContractValue, StoreError> {
    Ok(ContractValue::new(
        text_column(row, 1)?,
        text_column(row, 2)?.parse()?,
        text_column(row, 3)?,
        security_type_from_row(row)?,
    ))
}

fn security_type_from_row(row: &Row) -> Result<SecurityType, StoreError> {
    Ok(match text_column(row, 4)?.as_str() {
        "future" => SecurityType::Future {
            last_trading_day: last_trading_day_from_row(row)?,
            multiplier: text_column(row, 8)?.parse()?,
            trading_class: text_column(row, 9)?,
        },
        "option" => SecurityType::Option {
            last_trading_day: last_trading_day_from_row(row)?,
            strike: text_column(row, 6)?.parse()?,
            right: text_column(row, 7)?.parse()?,
            multiplier: text_column(row, 8)?.parse()?,
            trading_class: text_column(row, 9)?,
        },
        "stock" => SecurityType::Stock,
        name => return Err(invalid_security_type(name)),
    })
}

fn last_trading_day_from_row(row: &Row) -> Result<Date, StoreError> {
    text_column(row, 5)?.parse().map_err(StoreError::new)
}

#[cfg(test)]
mod tests {
    use super::{super::test::contract_store_tests, *};
    use crate::store::turso::create_test_database;

    contract_store_tests!(TursoContractStore::new(create_test_database().await));
}
