//! A Turso size tick store.

use super::SizeTickStore;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use pickat_core::{
    ContractId, Tick, TickType,
    store::{
        StoreError,
        turso::{format_timestamp, integer_column, parse_timestamp, text_column},
    },
};
use turso::{
    Database, Value, params_from_iter,
    transaction::{Transaction, TransactionBehavior},
};

/// A size tick store by Turso.
pub struct TursoSizeTickStore {
    database: Database,
}

impl TursoSizeTickStore {
    /// Creates a store.
    pub const fn new(database: Database) -> Self {
        Self { database }
    }
}

#[async_trait]
impl SizeTickStore for TursoSizeTickStore {
    async fn create(&self, contract_id: ContractId, ticks: &[Tick<u64>]) -> Result<(), StoreError> {
        let mut connection = self.database.connect()?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        for tick in ticks {
            transaction
                .execute(
                    "insert into size_ticks (contract_id, type, value, created_at) \
                     values (?1, ?2, ?3, ?4) \
                     on conflict (contract_id, type, created_at) do update set value = excluded.value",
                    (
                        i64::from(contract_id.value()),
                        tick.r#type().to_string(),
                        i64::try_from(tick.value())?,
                        format_timestamp(tick.time()),
                    ),
                )
                .await?;
        }

        transaction.commit().await?;

        Ok(())
    }

    async fn latest(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<Tick<u64>>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select type, value, max(created_at) as created_at \
                 from size_ticks \
                 where contract_id = ?1 and created_at >= ?2 \
                 group by type",
                (i64::from(contract_id.value()), format_timestamp(since)),
            )
            .await?;

        let mut ticks = vec![];

        while let Some(row) = rows.next().await? {
            ticks.push(Tick::new(
                TickType::from_str(&text_column(&row, 0)?)?,
                u64::try_from(integer_column(&row, 1)?)?,
                parse_timestamp(&text_column(&row, 2)?)?,
            ));
        }

        Ok(ticks)
    }

    async fn history(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
        types: &[TickType],
    ) -> Result<Vec<Tick<u64>>, StoreError> {
        if types.is_empty() {
            return Ok(vec![]);
        }

        let placeholders = (3..3 + types.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut rows = self
            .database
            .connect()?
            .query(
                &format!(
                    "select type, value, created_at \
                     from size_ticks \
                     where contract_id = ?1 and created_at >= ?2 and type in ({placeholders}) \
                     order by created_at"
                ),
                params_from_iter(
                    [
                        Value::Integer(contract_id.value().into()),
                        Value::Text(format_timestamp(since)),
                    ]
                    .into_iter()
                    .chain(
                        types
                            .iter()
                            .copied()
                            .map(|r#type| Value::Text(r#type.to_string())),
                    ),
                ),
            )
            .await?;

        let mut ticks = vec![];

        while let Some(row) = rows.next().await? {
            ticks.push(Tick::new(
                TickType::from_str(&text_column(&row, 0)?)?,
                u64::try_from(integer_column(&row, 1)?)?,
                parse_timestamp(&text_column(&row, 2)?)?,
            ));
        }

        Ok(ticks)
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::size_tick_store_tests, *};
    use crate::{TursoContractStore, store::turso::create_test_database};

    size_tick_store_tests!({
        let database = create_test_database().await;
        (
            TursoContractStore::new(database.clone()),
            TursoSizeTickStore::new(database),
        )
    });
}
