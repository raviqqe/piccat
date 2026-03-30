//! A PostgreSQL size tick store.

use super::SizeTickStore;
use crate::{ContractId, Tick, TickType, TickValue, trade_store::StoreError};
use alloc::collections::BTreeSet;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use itertools::Itertools;
use sqlx::{PgPool, Row};
use std::collections::HashMap;

/// A size tick store backed by PostgreSQL.
#[derive(Debug)]
pub struct PostgresSizeTickStore {
    pool: PgPool,
}

impl PostgresSizeTickStore {
    /// Creates a store.
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl SizeTickStore for PostgresSizeTickStore {
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError> {
        sqlx::query(
            "insert into size_ticks (contract_id, type, value, created_at) \
             values ($1, $2::tick_type, $3, $4)",
        )
        .bind(contract_id.value() as i32)
        .bind(tick.r#type().to_string())
        .bind(
            i64::try_from(tick.value().decimal())
                .map_err(|error| StoreError::new(error.to_string()))?,
        )
        .bind(tick.time())
        .execute(&self.pool)
        .await
        .map_err(|error| StoreError::new(error.to_string()))?;

        Ok(())
    }

    async fn latest(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<HashMap<ContractId, Vec<Tick>>, StoreError> {
        Ok(sqlx::query(
            "select distinct on (contract_id, type) contract_id, type::text, value, created_at \
             from size_ticks \
             where contract_id = any($1) \
             order by contract_id, type, created_at desc",
        )
        .bind(
            contract_ids
                .iter()
                .map(|id| id.value() as i32)
                .collect::<Vec<_>>(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StoreError::new(error.to_string()))?
        .into_iter()
        .map(|row| {
            Ok((
                ContractId::new(row.get::<i32, _>("contract_id") as u32),
                Tick::new(
                    TickType::from_str(row.get::<&str, _>("type"))
                        .map_err(|value| StoreError::new(format!("invalid tick type: {value}")))?,
                    TickValue::Size(row.get::<i64, _>("value").into()),
                    row.get::<DateTime<Utc>, _>("created_at"),
                ),
            ))
        })
        .collect::<Result<Vec<_>, StoreError>>()?
        .into_iter()
        .into_group_map())
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::*;
    use crate::{ContractStore, ContractValue, PostgresContractStore};
    use rust_decimal::Decimal;
    use uuid::Uuid;

    async fn create_pool() -> PgPool {
        let pool = PgPool::connect(&std::env::var("POSTGRES_URL").unwrap())
            .await
            .unwrap();
        sqlx::migrate!("migrations/postgres")
            .run(&pool)
            .await
            .unwrap();
        pool
    }

    async fn create_contract(pool: &PgPool) -> ContractId {
        let symbol = Uuid::now_v7().simple().to_string().to_uppercase();
        PostgresContractStore::new(pool.clone())
            .create(&ContractValue::new(symbol, "USD".into(), "SMART".into()))
            .await
            .unwrap()
            .id()
    }

    fn time(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }

    #[tokio::test]
    async fn create_and_get_latest() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresSizeTickStore::new(pool);

        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(&[contract_id].into()).await.unwrap();

        assert_eq!(result[&contract_id].len(), 1);
        assert_eq!(result[&contract_id][0].r#type(), TickType::Volume);
        assert_eq!(
            result[&contract_id][0].value().decimal(),
            Decimal::new(1000, 0),
        );
    }

    #[tokio::test]
    async fn return_latest_tick_per_type() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresSizeTickStore::new(pool);

        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();
        store
            .create(
                contract_id,
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(2),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(&[contract_id].into()).await.unwrap();

        assert_eq!(result[&contract_id].len(), 1);
        assert_eq!(
            result[&contract_id][0].value().decimal(),
            Decimal::new(1000, 0),
        );
    }

    #[tokio::test]
    async fn filter_by_contract() {
        let pool = create_pool().await;
        let first = create_contract(&pool).await;
        let second = create_contract(&pool).await;
        let store = PostgresSizeTickStore::new(pool);

        store
            .create(
                first,
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();
        store
            .create(
                second,
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(&[first].into()).await.unwrap();

        assert_eq!(result[&first].len(), 1);
        assert_eq!(result[&first][0].value().decimal(), Decimal::new(500, 0),);
    }

    #[tokio::test]
    async fn return_empty_for_unknown_contract() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresSizeTickStore::new(pool);

        let result = store.latest(&[contract_id].into()).await.unwrap();

        assert!(!result.contains_key(&contract_id));
    }

    #[tokio::test]
    async fn return_multiple_contracts() {
        let pool = create_pool().await;
        let first = create_contract(&pool).await;
        let second = create_contract(&pool).await;
        let store = PostgresSizeTickStore::new(pool);

        store
            .create(
                first,
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();
        store
            .create(
                second,
                &Tick::new(
                    TickType::Ask,
                    TickValue::Size(Decimal::new(100, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(&[first, second].into()).await.unwrap();

        assert_eq!(result[&first].len(), 1);
        assert_eq!(result[&second].len(), 1);
    }
}
