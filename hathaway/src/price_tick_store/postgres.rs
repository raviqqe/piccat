//! A PostgreSQL price tick store.

use super::PriceTickStore;
use crate::{BrokerError, Tick, TickType, TickValue};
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
    /// Connects to a database.
    pub async fn new(url: &str) -> Result<Self, sqlx::Error> {
        Ok(Self {
            pool: PgPool::connect(url).await?,
        })
    }
}

#[async_trait]
impl PriceTickStore for PostgresPriceTickStore {
    async fn create(&self, symbol: &str, tick: &Tick) -> Result<(), BrokerError> {
        sqlx::query(
            "insert into price_ticks (symbol, type, value, created_at) values ($1, $2, $3, $4)",
        )
        .bind(symbol)
        .bind(tick.r#type().to_string())
        .bind(tick.value().decimal())
        .bind(tick.time())
        .execute(&self.pool)
        .await
        .map_err(|error| BrokerError::Database(error.to_string()))?;

        Ok(())
    }

    async fn latest(&self, symbols: &[String]) -> Result<HashMap<String, Vec<Tick>>, BrokerError> {
        Ok(sqlx::query(
            "select distinct on (symbol, type) symbol, type, value, created_at \
             from price_ticks \
             where symbol = any($1) \
             order by symbol, type, created_at desc",
        )
        .bind(symbols)
        .fetch_all(&self.pool)
        .await
        .map_err(|error| BrokerError::Database(error.to_string()))?
        .into_iter()
        .map(|row| {
            Ok((
                row.get::<String, _>("symbol"),
                Tick::new(
                    TickType::from_str(row.get::<&str, _>("type")).map_err(|value| {
                        BrokerError::Database(format!("invalid tick type: {value}"))
                    })?,
                    TickValue::Price(row.get::<Decimal, _>("value")),
                    row.get::<DateTime<Utc>, _>("created_at"),
                ),
            ))
        })
        .collect::<Result<Vec<_>, BrokerError>>()?
        .into_iter()
        .into_group_map())
    }
}
