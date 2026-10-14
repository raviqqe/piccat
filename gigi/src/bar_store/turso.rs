//! A Turso bar store.

use super::BarStore;
use crate::{bar::Bar, bar_interval::BarInterval};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{
    ContractId,
    store::{
        StoreError,
        turso::{format_timestamp, integer_column, parse_timestamp, text_column},
    },
};
use turso::{Database, Row, Value};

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
    async fn create(&self, contract_id: ContractId, bar: &Bar) -> Result<(), StoreError> {
        self.database
            .connect()?
            .execute(
                "insert into bars \
                 (contract_id, interval, opened_at, open, high, low, close, volume, trade_count) \
                 values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                (
                    i64::from(contract_id.value()),
                    sqlite_modifier(bar.interval()),
                    format_timestamp(bar.opened_at()),
                    bar.open().to_string(),
                    bar.high().to_string(),
                    bar.low().to_string(),
                    bar.close().to_string(),
                    i64::try_from(bar.volume())?,
                    i64::from(bar.trade_count()),
                ),
            )
            .await?;

        Ok(())
    }

    async fn latest(
        &self,
        contract_id: ContractId,
        interval: BarInterval,
        since: Option<DateTime<Utc>>,
    ) -> Result<Option<Bar>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select opened_at, open, high, low, close, volume, trade_count \
                 from bars \
                 where contract_id = ?1 and interval = ?2 \
                   and (?3 is null or opened_at >= ?3) \
                 order by opened_at desc limit 1",
                (
                    i64::from(contract_id.value()),
                    sqlite_modifier(interval),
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
        interval: BarInterval,
        since: DateTime<Utc>,
    ) -> Result<Vec<Bar>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select opened_at, open, high, low, close, volume, trade_count \
                 from bars \
                 where contract_id = ?1 and interval = ?2 and opened_at >= ?3 \
                 order by opened_at",
                (
                    i64::from(contract_id.value()),
                    sqlite_modifier(interval),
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

fn bar_from_row(row: &Row, interval: BarInterval) -> Result<Bar, StoreError> {
    Ok(Bar::new(
        interval,
        parse_timestamp(&text_column(row, 0)?)?,
        text_column(row, 1)?.parse()?,
        text_column(row, 2)?.parse()?,
        text_column(row, 3)?.parse()?,
        text_column(row, 4)?.parse()?,
        u64::try_from(integer_column(row, 5)?)?,
        u32::try_from(integer_column(row, 6)?)?,
    ))
}

const fn sqlite_modifier(interval: BarInterval) -> &'static str {
    match interval {
        BarInterval::Minute => "1 minute",
        BarInterval::FiveMinute => "5 minutes",
        BarInterval::FifteenMinute => "15 minutes",
        BarInterval::ThirtyMinute => "30 minutes",
        BarInterval::Hour => "1 hour",
        BarInterval::FourHour => "4 hours",
        BarInterval::Day => "1 day",
    }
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
    fn map_intervals_to_sqlite_modifiers() {
        assert_eq!(sqlite_modifier(BarInterval::Minute), "1 minute");
        assert_eq!(sqlite_modifier(BarInterval::FiveMinute), "5 minutes");
        assert_eq!(sqlite_modifier(BarInterval::FifteenMinute), "15 minutes");
        assert_eq!(sqlite_modifier(BarInterval::ThirtyMinute), "30 minutes");
        assert_eq!(sqlite_modifier(BarInterval::Hour), "1 hour");
        assert_eq!(sqlite_modifier(BarInterval::FourHour), "4 hours");
        assert_eq!(sqlite_modifier(BarInterval::Day), "1 day");
    }
}
