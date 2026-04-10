//! A Turso price tick store.

use super::PriceTickStore;
use crate::{
    ContractId, Tick, TickType, TickValue,
    store::{
        StoreError,
        turso::{format_timestamp, parse_timestamp, text_column},
    },
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use turso::Database;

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
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError> {
        self.database
            .connect()?
            .execute(
                "insert into price_ticks (contract_id, type, value, created_at) \
                 values (?1, ?2, ?3, ?4)",
                (
                    i64::from(contract_id.value()),
                    tick.r#type().to_string(),
                    tick.value().decimal().to_string(),
                    format_timestamp(tick.time()),
                ),
            )
            .await?;

        Ok(())
    }

    async fn latest(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<Tick>, StoreError> {
        let connection = self.database.connect()?;
        let mut rows = connection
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
                TickValue::Price(text_column(&row, 1)?.parse()?),
                parse_timestamp(&text_column(&row, 2)?)?,
            ));
        }

        Ok(ticks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ContractStore, ContractValue, Currency, TursoContractStore,
        store::turso::create_test_database,
    };
    use rust_decimal::Decimal;

    async fn create_contract_with_symbol(database: &Database, symbol: &str) -> ContractId {
        TursoContractStore::new(database.clone())
            .create(&ContractValue::new(
                symbol.into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap()
            .id()
    }

    async fn create_contract(database: &Database) -> ContractId {
        create_contract_with_symbol(database, "AAPL").await
    }

    fn time(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }

    #[tokio::test]
    async fn create_and_get_latest() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoPriceTickStore::new(database);

        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(150, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(contract_id, time(0)).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].r#type(), TickType::Close);
        assert_eq!(result[0].value().decimal(), Decimal::new(150, 0));
    }

    #[tokio::test]
    async fn return_latest_tick_per_type() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoPriceTickStore::new(database);

        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(100, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();
        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(200, 0)),
                    time(2),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(contract_id, time(0)).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value().decimal(), Decimal::new(200, 0));
    }

    #[tokio::test]
    async fn filter_by_contract() {
        let database = create_test_database().await;
        let first = create_contract_with_symbol(&database, "AAPL").await;
        let second = create_contract_with_symbol(&database, "MSFT").await;
        let store = TursoPriceTickStore::new(database);

        store
            .create(
                first,
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(150, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();
        store
            .create(
                second,
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(200, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(first, time(0)).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value().decimal(), Decimal::new(150, 0));
    }

    #[tokio::test]
    async fn return_empty_for_unknown_contract() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoPriceTickStore::new(database);

        assert!(store.latest(contract_id, time(0)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn exclude_ticks_before_since() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoPriceTickStore::new(database);

        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(100, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();
        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(200, 0)),
                    time(3),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(contract_id, time(2)).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value().decimal(), Decimal::new(200, 0));
    }
}
