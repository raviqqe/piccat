//! A PostgreSQL price tick store.

use super::PriceTickStore;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use mafty::{ContractId, Tick, TickType, store::StoreError};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};

/// A price tick store by PostgreSQL.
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
                 values ($1, $2::tick_type, $3, $4) \
                 on conflict (contract_id, type, created_at) do update set value = excluded.value",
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
            "select tick_types.type::text, latest.value, latest.created_at \
             from unnest(enum_range(null::tick_type)) as tick_types (type) \
             cross join lateral ( \
                 select value, created_at \
                 from price_ticks \
                 where contract_id = $1 and type = tick_types.type and created_at >= $2 \
                 order by created_at desc \
                 limit 1 \
             ) latest",
        )
        .bind(contract_id.value() as i32)
        .bind(since)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| {
            Ok(Tick::new(
                TickType::from_str(row.get::<&str, _>("type"))?,
                row.get::<Decimal, _>("value"),
                row.get::<DateTime<Utc>, _>("created_at"),
            ))
        })
        .collect()
    }

    async fn history(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
        types: &[TickType],
    ) -> Result<Vec<Tick<Decimal>>, StoreError> {
        if types.is_empty() {
            return Ok(vec![]);
        }

        sqlx::query(
            "select type::text, value, created_at \
             from price_ticks \
             where contract_id = $1 and created_at >= $2 and type::text = any($3) \
             order by created_at",
        )
        .bind(contract_id.value() as i32)
        .bind(since)
        .bind(types.iter().map(TickType::to_string).collect::<Vec<_>>())
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| {
            Ok(Tick::new(
                TickType::from_str(row.get::<&str, _>("type"))?,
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
