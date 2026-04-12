//! A Turso price tick store.

use super::PriceTickStore;
use crate::{
    ContractId, Tick, TickType,
    store::{
        StoreError,
        turso::{format_timestamp, parse_timestamp, text_column},
    },
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use rust_decimal::Decimal;
use turso::{
    Database,
    transaction::{Transaction, TransactionBehavior},
};

/// A price tick store backed by Turso.
#[derive(Clone, Debug)]
pub struct TursoPriceTickStore {
    database: Database,
}

impl TursoPriceTickStore {
    /// Creates a store.
    pub const fn new(database: Database) -> Self {
        Self { database }
    }
}

#[async_trait]
impl PriceTickStore for TursoPriceTickStore {
    async fn create(
        &self,
        contract_id: ContractId,
        ticks: &[Tick<Decimal>],
    ) -> Result<(), StoreError> {
        let mut connection = self.database.connect()?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        for tick in ticks {
            transaction
                .execute(
                    "insert into price_ticks (contract_id, type, value, created_at) \
                     values (?1, ?2, ?3, ?4)",
                    (
                        i64::from(contract_id.value()),
                        tick.r#type().to_string(),
                        tick.value().to_string(),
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
    ) -> Result<Vec<Tick<Decimal>>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select type, value, max(created_at) as created_at \
                 from price_ticks \
                 where contract_id = ?1 and created_at >= ?2 \
                 group by type",
                (i64::from(contract_id.value()), format_timestamp(since)),
            )
            .await?;

        let mut ticks = vec![];

        while let Some(row) = rows.next().await? {
            ticks.push(Tick::new(
                TickType::from_str(&text_column(&row, 0)?)
                    .map_err(|value| StoreError::new(format!("invalid tick type: {value}")))?,
                text_column(&row, 1)?.parse()?,
                parse_timestamp(&text_column(&row, 2)?)?,
            ));
        }

        Ok(ticks)
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::price_tick_store_tests, *};
    use crate::{TursoContractStore, store::turso::create_test_database};

    price_tick_store_tests!({
        let database = create_test_database().await;
        (
            TursoContractStore::new(database.clone()),
            TursoPriceTickStore::new(database),
        )
    });
}
