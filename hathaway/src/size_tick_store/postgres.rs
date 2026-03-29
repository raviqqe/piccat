//! A PostgreSQL size tick store.

use super::SizeTickStore;
use crate::{BrokerError, Tick, TickType, TickValue};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::str::FromStr;
use itertools::Itertools;
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use uuid::Uuid;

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
    async fn create(&self, contract_id: Uuid, tick: &Tick) -> Result<(), BrokerError> {
        sqlx::query(
            "insert into size_ticks (contract_id, type, value, created_at) \
             values ($1, $2, $3, $4)",
        )
        .bind(contract_id)
        .bind(tick.r#type().to_string())
        .bind(
            i64::try_from(tick.value().decimal())
                .map_err(|error| BrokerError::Database(error.to_string()))?,
        )
        .bind(tick.time())
        .execute(&self.pool)
        .await
        .map_err(|error| BrokerError::Database(error.to_string()))?;

        Ok(())
    }

    async fn latest(&self, contract_ids: &[Uuid]) -> Result<HashMap<Uuid, Vec<Tick>>, BrokerError> {
        Ok(sqlx::query(
            "select distinct on (contract_id, type) contract_id, type, value, created_at \
             from size_ticks \
             where contract_id = any($1) \
             order by contract_id, type, created_at desc",
        )
        .bind(contract_ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|error| BrokerError::Database(error.to_string()))?
        .into_iter()
        .map(|row| {
            Ok((
                row.get::<Uuid, _>("contract_id"),
                Tick::new(
                    TickType::from_str(row.get::<&str, _>("type")).map_err(|value| {
                        BrokerError::Database(format!("invalid tick type: {value}"))
                    })?,
                    TickValue::Size(row.get::<i64, _>("value").into()),
                    row.get::<DateTime<Utc>, _>("created_at"),
                ),
            ))
        })
        .collect::<Result<Vec<_>, BrokerError>>()?
        .into_iter()
        .into_group_map())
    }
}
