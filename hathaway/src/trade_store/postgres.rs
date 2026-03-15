//! A PostgreSQL trade store.

use super::StoreError;
use crate::{Order, OrderSide, OrderType, TradeDecision, trade_store::TradeStore};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use log::debug;
use rust_decimal::Decimal;
use sqlx::{PgPool, Row, postgres::PgRow};
use uuid::Uuid;

/// A trade store backed by a PostgreSQL-compatible database.
#[derive(Debug)]
pub struct PostgresTradeStore {
    pool: PgPool,
}

impl PostgresTradeStore {
    /// Connects to a database.
    pub async fn new(url: &str) -> Result<Self, StoreError> {
        Ok(Self {
            pool: PgPool::connect(url).await?,
        })
    }
}

#[async_trait]
impl TradeStore for PostgresTradeStore {
    async fn create_order(&self, order: &Order) -> Result<Uuid, StoreError> {
        debug!("recording order {} for {}", order.id(), order.symbol());

        let (r#type, limit_price) = match order.r#type() {
            OrderType::Market => ("market", None),
            OrderType::Limit { price } => ("limit", Some(price)),
        };

        sqlx::query(
            "INSERT INTO orders (id, symbol, side, order_type, limit_price, quantity, failed, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(order.id())
        .bind(order.symbol())
        .bind(serialize_order_side(order.side()))
        .bind(r#type)
        .bind(limit_price)
        .bind(order.quantity())
        .bind(order.failed())
        .bind(order.created_at())
        .execute(&self.pool)
        .await?;

        Ok(order.id())
    }

    async fn update_order_failed(&self, id: Uuid, failed: bool) -> Result<(), StoreError> {
        debug!("updating order {id} failed={failed}");

        sqlx::query("UPDATE orders SET failed = $1 WHERE id = $2")
            .bind(failed)
            .bind(id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn create_decision(&self, decision: &TradeDecision) -> Result<(), StoreError> {
        debug!(
            "recording decision with {} actions",
            decision.actions().len()
        );

        sqlx::query(
            "INSERT INTO decisions (actions, market_outlook, risk_assessment) VALUES ($1, $2, $3)",
        )
        .bind(serde_json::to_value(decision.actions())?)
        .bind(decision.market_outlook())
        .bind(decision.risk_assessment())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError> {
        debug!("fetching orders from {from} to {to}");

        sqlx::query(
            "SELECT id, symbol, side, order_type, limit_price, quantity, failed, created_at
             FROM orders
             WHERE created_at >= $1 AND created_at <= $2
             ORDER BY created_at",
        )
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(Order::try_from)
        .collect()
    }
}

impl TryFrom<&PgRow> for Order {
    type Error = StoreError;

    fn try_from(row: &PgRow) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            row.try_get("id")?,
            row.try_get::<String, _>("symbol")?,
            deserialize_order_side(&row.try_get::<String, _>("side")?)?,
            match row.try_get::<String, _>("order_type")?.as_str() {
                "market" => OrderType::Market,
                "limit" => OrderType::Limit {
                    price: row
                        .try_get::<Option<Decimal>, _>("limit_price")?
                        .ok_or_else(|| {
                            StoreError::Query("missing limit price for limit order".into())
                        })?,
                },
                other => return Err(StoreError::Query(format!("unknown order type: {other}"))),
            },
            row.try_get("quantity")?,
            row.try_get("failed")?,
            row.try_get("created_at")?,
        ))
    }
}

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Configuration(_)
            | sqlx::Error::Database(_)
            | sqlx::Error::Io(_)
            | sqlx::Error::Tls(_) => Self::Connection(error.to_string()),
            _ => Self::Query(error.to_string()),
        }
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(error: serde_json::Error) -> Self {
        Self::Query(error.to_string())
    }
}

const fn serialize_order_side(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    }
}

fn deserialize_order_side(value: &str) -> Result<OrderSide, StoreError> {
    match value {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        other => Err(StoreError::Query(format!("unknown order side: {other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize_buy_side() {
        assert_eq!(serialize_order_side(OrderSide::Buy), "buy");
    }

    #[test]
    fn serialize_sell_side() {
        assert_eq!(serialize_order_side(OrderSide::Sell), "sell");
    }

    #[test]
    fn deserialize_buy_side() {
        assert_eq!(deserialize_order_side("buy").unwrap(), OrderSide::Buy);
    }

    #[test]
    fn deserialize_sell_side() {
        assert_eq!(deserialize_order_side("sell").unwrap(), OrderSide::Sell);
    }

    #[test]
    fn reject_unknown_order_side() {
        assert!(deserialize_order_side("short").is_err());
    }
}
