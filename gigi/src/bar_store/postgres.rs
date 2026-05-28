//! A PostgreSQL bar store.

use super::BarStore;
use crate::{bar::Bar, bar_interval::BarInterval};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{ContractId, store::StoreError};
use rust_decimal::Decimal;
use sqlx::{
    PgPool, Row,
    postgres::{PgRow, types::PgInterval},
};

const MICROSECONDS_PER_SECOND: i64 = 1_000_000;

/// A bar store by PostgreSQL.
pub struct PostgresBarStore {
    pool: PgPool,
}

impl PostgresBarStore {
    /// Creates a store.
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl BarStore for PostgresBarStore {
    async fn create(&self, contract_id: ContractId, bar: &Bar) -> Result<(), StoreError> {
        sqlx::query(
            "insert into bars \
             (contract_id, interval, opened_at, open, high, low, close, volume, trade_count) \
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(contract_id.value() as i32)
        .bind(to_pg_interval(bar.interval()))
        .bind(bar.opened_at())
        .bind(bar.open())
        .bind(bar.high())
        .bind(bar.low())
        .bind(bar.close())
        .bind(i64::try_from(bar.volume())?)
        .bind(bar.trade_count() as i32)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn latest(
        &self,
        contract_id: ContractId,
        interval: BarInterval,
        since: Option<DateTime<Utc>>,
    ) -> Result<Option<Bar>, StoreError> {
        sqlx::query(
            "select opened_at, open, high, low, close, volume, trade_count \
             from bars \
             where contract_id = $1 and interval = $2 \
               and ($3::timestamptz is null or opened_at >= $3) \
             order by opened_at desc limit 1",
        )
        .bind(contract_id.value() as i32)
        .bind(to_pg_interval(interval))
        .bind(since)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| bar_from_row(&row, interval))
        .transpose()
    }

    async fn history(
        &self,
        contract_id: ContractId,
        interval: BarInterval,
        since: DateTime<Utc>,
    ) -> Result<Vec<Bar>, StoreError> {
        sqlx::query(
            "select opened_at, open, high, low, close, volume, trade_count \
             from bars \
             where contract_id = $1 and interval = $2 and opened_at >= $3 \
             order by opened_at",
        )
        .bind(contract_id.value() as i32)
        .bind(to_pg_interval(interval))
        .bind(since)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| bar_from_row(&row, interval))
        .collect()
    }
}

fn bar_from_row(row: &PgRow, interval: BarInterval) -> Result<Bar, StoreError> {
    Ok(Bar::new(
        interval,
        row.get::<DateTime<Utc>, _>("opened_at"),
        row.get::<Decimal, _>("open"),
        row.get::<Decimal, _>("high"),
        row.get::<Decimal, _>("low"),
        row.get::<Decimal, _>("close"),
        u64::try_from(row.get::<i64, _>("volume"))?,
        u32::try_from(row.get::<i32, _>("trade_count"))?,
    ))
}

const fn to_pg_interval(interval: BarInterval) -> PgInterval {
    PgInterval {
        months: 0,
        days: 0,
        microseconds: interval.seconds() * MICROSECONDS_PER_SECOND,
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::bar_store_tests, *};
    use crate::{PostgresContractStore, postgres_test::create_pool};

    bar_store_tests!({
        let pool = create_pool().await;
        (
            PostgresContractStore::new(pool.clone()),
            PostgresBarStore::new(pool),
        )
    });

    #[test]
    fn encode_minute_as_microseconds() {
        assert_eq!(
            to_pg_interval(BarInterval::Minute),
            PgInterval {
                months: 0,
                days: 0,
                microseconds: 60 * MICROSECONDS_PER_SECOND,
            },
        );
    }

    #[test]
    fn encode_day_as_microseconds() {
        assert_eq!(
            to_pg_interval(BarInterval::Day),
            PgInterval {
                months: 0,
                days: 0,
                microseconds: 24 * 60 * 60 * MICROSECONDS_PER_SECOND,
            },
        );
    }
}
