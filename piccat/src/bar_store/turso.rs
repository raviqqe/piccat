//! A Turso bar store.

use super::BarStore;
use async_trait::async_trait;
use core::time::Duration;
use jiff::Timestamp;
use piccat_core::{
    Bar, ContractId,
    store::{
        StoreError,
        turso::{format_timestamp, integer_column, parse_timestamp, text_column},
    },
};
use turso::{
    Database, Row, Value,
    transaction::{Transaction, TransactionBehavior},
};

/// A bar store by Turso.
pub struct TursoBarStore {
    database: Database,
}

impl TursoBarStore {
    /// Creates a store.
    pub const fn new(database: Database) -> Self {
        Self { database }
    }
}

#[async_trait]
impl BarStore for TursoBarStore {
    async fn create(&self, contract_id: ContractId, bars: &[Bar]) -> Result<(), StoreError> {
        let mut connection = self.database.connect()?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        for bar in bars {
            transaction
                .execute(
                    "insert into bars \
                     (contract_id, interval, opened_at, open, high, low, close, volume, \
                      trade_count, vwap) \
                     values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    (
                        i64::from(contract_id.value()),
                        format_interval(bar.interval())?,
                        format_timestamp(bar.opened_at()),
                        bar.open().to_string(),
                        bar.high().to_string(),
                        bar.low().to_string(),
                        bar.close().to_string(),
                        i64::try_from(bar.volume())?,
                        i64::from(bar.trade_count()),
                        bar.vwap().to_string(),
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
        interval: Duration,
        since: Option<Timestamp>,
    ) -> Result<Option<Bar>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select opened_at, open, high, low, close, volume, trade_count, vwap \
                 from bars \
                 where contract_id = ?1 and interval = ?2 \
                   and (?3 is null or opened_at >= ?3) \
                 order by opened_at desc limit 1",
                (
                    i64::from(contract_id.value()),
                    format_interval(interval)?,
                    since
                        .map(|time| Value::Text(format_timestamp(time)))
                        .unwrap_or(Value::Null),
                ),
            )
            .await?;

        rows.next()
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
        let mut rows = self
            .database
            .connect()?
            .query(
                "select opened_at, open, high, low, close, volume, trade_count, vwap \
                 from bars \
                 where contract_id = ?1 and interval = ?2 and opened_at >= ?3 \
                 order by opened_at",
                (
                    i64::from(contract_id.value()),
                    format_interval(interval)?,
                    format_timestamp(since),
                ),
            )
            .await?;

        let mut bars = vec![];

        while let Some(row) = rows.next().await? {
            bars.push(bar_from_row(&row, interval)?);
        }

        Ok(bars)
    }
}

fn bar_from_row(row: &Row, interval: Duration) -> Result<Bar, StoreError> {
    Ok(Bar::new(
        interval,
        parse_timestamp(&text_column(row, 0)?)?,
        text_column(row, 1)?.parse()?,
        text_column(row, 2)?.parse()?,
        text_column(row, 3)?.parse()?,
        text_column(row, 4)?.parse()?,
        u64::try_from(integer_column(row, 5)?)?,
        u32::try_from(integer_column(row, 6)?)?,
        text_column(row, 7)?.parse()?,
    ))
}

fn format_interval(interval: Duration) -> Result<i64, StoreError> {
    if interval.subsec_nanos() != 0 {
        return Err(StoreError::new(format!(
            "fractional interval: {interval:?}"
        )));
    }

    Ok(interval.as_secs().try_into()?)
}

#[cfg(test)]
mod tests {
    use super::{super::test::bar_store_tests, *};
    use crate::{TursoContractStore, store::turso::create_test_database};

    bar_store_tests!({
        let database = create_test_database().await;
        (
            TursoContractStore::new(database.clone()),
            TursoBarStore::new(database),
        )
    });

    #[test]
    fn format_interval_in_seconds() {
        assert_eq!(format_interval(Duration::from_mins(1)).unwrap(), 60);
    }

    #[test]
    fn reject_fractional_interval() {
        assert!(format_interval(Duration::from_millis(1_500)).is_err());
    }

    #[test]
    fn reject_out_of_range_interval() {
        assert!(format_interval(Duration::from_secs(u64::MAX)).is_err());
    }
}
