//! A PostgreSQL price tick store.

use super::PriceTickStore;
use crate::{ContractId, Tick, TickType, TickValue, trade_store::StoreError};
use alloc::collections::BTreeSet;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use itertools::Itertools;
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use std::collections::HashMap;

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
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError> {
        sqlx::query(
            "insert into price_ticks (contract_id, type, value, created_at) \
             values ($1, $2::tick_type, $3, $4)",
        )
        .bind(contract_id.value() as i32)
        .bind(tick.r#type().to_string())
        .bind(tick.value().decimal())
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
             from price_ticks \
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
                    TickValue::Price(row.get::<Decimal, _>("value")),
                    row.get::<DateTime<Utc>, _>("created_at"),
                ),
            ))
        })
        .collect::<Result<Vec<_>, StoreError>>()?
        .into_iter()
        .into_group_map())
    }
}
