//! A PostgreSQL price tick store.

use super::PriceTickStore;
use crate::{ContractId, Tick, TickType, store::StoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};

/// A price tick store backed by PostgreSQL.
#[derive(Debug)]
pub struct PostgresPriceTickStore {
    pool: PgPool,
}

impl PostgresPriceTickStore {
    /// Creates a store.
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl PriceTickStore for PostgresPriceTickStore {
    async fn create(
        &self,
        contract_id: ContractId,
        ticks: &[Tick<Decimal>],
    ) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await?;

        for tick in ticks {
            sqlx::query(
                "insert into price_ticks (contract_id, type, value, created_at) \
                 values ($1, $2::tick_type, $3, $4)",
            )
            .bind(contract_id.value() as i32)
            .bind(tick.r#type().to_string())
            .bind(tick.value())
            .bind(tick.time())
            .execute(&mut *transaction)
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
        sqlx::query(
            "select distinct on (type) type::text, value, created_at \
             from price_ticks \
             where contract_id = $1 and created_at >= $2 \
             order by type, created_at desc",
        )
        .bind(contract_id.value() as i32)
        .bind(since)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| {
            Ok(Tick::new(
                TickType::from_str(row.get::<&str, _>("type"))
                    .map_err(|value| StoreError::new(format!("invalid tick type: {value}")))?,
                row.get::<Decimal, _>("value"),
                row.get::<DateTime<Utc>, _>("created_at"),
            ))
        })
        .collect()
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::price_tick_store_tests, *};
    use crate::{PostgresContractStore, postgres_test::create_pool};

    price_tick_store_tests!({
        let pool = create_pool().await;
        (
            PostgresContractStore::new(pool.clone()),
            PostgresPriceTickStore::new(pool),
        )
    });
}
