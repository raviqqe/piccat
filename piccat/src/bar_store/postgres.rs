//! A PostgreSQL bar store.

use super::BarStore;
use async_trait::async_trait;
use core::time::Duration;
use deadpool_postgres::Pool;
use jiff::Timestamp;
use piccat_core::{Bar, ContractId, store::StoreError};
use rust_decimal::Decimal;
use tokio_postgres::Row;

/// A bar store by PostgreSQL.
pub struct PostgresBarStore {
    pool: Pool,
}

impl PostgresBarStore {
    /// Creates a store.
    pub const fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl BarStore for PostgresBarStore {
    async fn create(&self, contract_id: ContractId, bars: &[Bar]) -> Result<(), StoreError> {
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;
        let statement = transaction
            .prepare_cached(
                "insert into bars \
                 (contract_id, interval, opened_at, open, high, low, close, volume, \
                  trade_count, vwap) \
                 values ($1, make_interval(secs => $2), $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .await?;

        for bar in bars {
            transaction
                .execute(
                    &statement,
                    &[
                        &(contract_id.value() as i32),
                        &bar.interval().as_secs_f64(),
                        &bar.opened_at(),
                        &bar.open(),
                        &bar.high(),
                        &bar.low(),
                        &bar.close(),
                        &i64::try_from(bar.volume())?,
                        &(bar.trade_count() as i32),
                        &bar.vwap(),
                    ],
                )
                .await?;
        }

        transaction.commit().await?;

        Ok(())
    }

    async fn latest(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Option<Timestamp>,
    ) -> Result<Option<Bar>, StoreError> {
        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select opened_at, open, high, low, close, volume, trade_count, vwap \
                         from bars \
                         where contract_id = $1 and interval = make_interval(secs => $2) \
                           and ($3::timestamptz is null or opened_at >= $3) \
                         order by opened_at desc limit 1",
                    )
                    .await?,
                &[
                    &(contract_id.value() as i32),
                    &interval.as_secs_f64(),
                    &since,
                ],
            )
            .await?
            .map(|row| bar_from_row(&row, interval))
            .transpose()
    }

    async fn history(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
    ) -> Result<Vec<Bar>, StoreError> {
        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select opened_at, open, high, low, close, volume, trade_count, vwap \
                         from bars \
                         where contract_id = $1 and interval = make_interval(secs => $2) \
                           and opened_at >= $3 \
                         order by opened_at",
                    )
                    .await?,
                &[
                    &(contract_id.value() as i32),
                    &interval.as_secs_f64(),
                    &since,
                ],
            )
            .await?
            .into_iter()
            .map(|row| bar_from_row(&row, interval))
            .collect()
    }
}

fn bar_from_row(row: &Row, interval: Duration) -> Result<Bar, StoreError> {
    Ok(Bar::new(
        interval,
        row.try_get("opened_at")?,
        row.get::<_, Decimal>("open"),
        row.get::<_, Decimal>("high"),
        row.get::<_, Decimal>("low"),
        row.get::<_, Decimal>("close"),
        u64::try_from(row.get::<_, i64>("volume"))?,
        u32::try_from(row.get::<_, i32>("trade_count"))?,
        row.get::<_, Decimal>("vwap"),
    ))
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
}
