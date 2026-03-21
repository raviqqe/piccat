//! A PostgreSQL trade store.

use super::StoreError;
use crate::{
    Order, OrderFulfillment, OrderSide, OrderSubmission, OrderType, TradeDecision,
    trade_store::TradeStore,
};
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
    async fn create_order_submission(
        &self,
        submission: &OrderSubmission,
    ) -> Result<(), StoreError> {
        debug!("recording order submission for {}", submission.order_id(),);

        sqlx::query("insert into order_submissions (order_id, created_at) values ($1, $2)")
            .bind(submission.order_id())
            .bind(submission.created_at())
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn update_order_submission(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<(), StoreError> {
        match result {
            Ok(fulfillment) => {
                debug!("recording order fulfillment for {order_id}");

                sqlx::query(
                    "insert into order_fulfillments (order_id, price, created_at)
                     values ($1, $2, now())",
                )
                .bind(order_id)
                .bind(fulfillment.price())
                .execute(&self.pool)
                .await?;
            }
            Err(message) => {
                debug!("recording order failure for {order_id}");

                sqlx::query(
                    "insert into order_failures (order_id, message, created_at)
                     values ($1, $2, now())",
                )
                .bind(order_id)
                .bind(message)
                .execute(&self.pool)
                .await?;
            }
        }

        Ok(())
    }

    async fn create_decision(&self, decision: &TradeDecision) -> Result<(), StoreError> {
        debug!(
            "recording decision with {} actions",
            decision.actions().len()
        );

        let mut transaction = self.pool.begin().await?;

        let row = sqlx::query(
            "insert into decisions (market_outlook, risk_assessment) values ($1, $2) returning id",
        )
        .bind(decision.market_outlook())
        .bind(decision.risk_assessment())
        .fetch_one(&mut *transaction)
        .await?;

        let decision_id: Uuid = row.try_get("id")?;

        for action in decision.actions() {
            let order = action.order();
            let (order_type, limit_price) = serialize_order_type(order.r#type());

            sqlx::query(
                "insert into orders (id, symbol, side, order_type, limit_price, quantity, created_at)
                 values ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(order.id())
            .bind(order.symbol())
            .bind(serialize_order_side(order.side()))
            .bind(order_type)
            .bind(limit_price)
            .bind(order.quantity())
            .bind(order.created_at())
            .execute(&mut *transaction)
            .await?;

            sqlx::query(
                "insert into trade_actions (decision_id, order_id, rationale, confidence)
                 values ($1, $2, $3, $4)",
            )
            .bind(decision_id)
            .bind(order.id())
            .bind(action.rationale())
            .bind(action.confidence())
            .execute(&mut *transaction)
            .await?;
        }

        transaction.commit().await?;

        Ok(())
    }

    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError> {
        debug!("fetching orders from {from} to {to}");

        sqlx::query(
            "select id, symbol, side, order_type, limit_price, quantity, created_at
             from orders
             where created_at between $1 and $2
             order by created_at",
        )
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(Order::try_from)
        .collect()
    }

    async fn order_submissions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, OrderSubmission)>, StoreError> {
        debug!("fetching concluded order submissions from {from} to {to}");

        sqlx::query(
            "select
                 orders.id,
                 orders.symbol,
                 orders.side,
                 orders.order_type,
                 orders.limit_price,
                 orders.quantity,
                 orders.created_at,
                 order_submissions.order_id,
                 order_fulfillments.price as fulfillment_price,
                 order_failures.message as failure_message,
                 order_submissions.created_at as submission_created_at
             from order_submissions
             join orders on orders.id = order_submissions.order_id
             left join order_fulfillments on order_fulfillments.order_id = order_submissions.order_id
             left join order_failures on order_failures.order_id = order_submissions.order_id
             where order_fulfillments.created_at between $1 and $2
                or order_failures.created_at between $1 and $2
             order by coalesce(order_fulfillments.created_at, order_failures.created_at)",
        )
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(|row| {
            let fulfillment_price: Option<Decimal> = row.try_get("fulfillment_price")?;
            let failure_message: Option<String> = row.try_get("failure_message")?;

            Ok((
                Order::try_from(row)?,
                OrderSubmission::restore(
                    row.try_get("order_id")?,
                    match (fulfillment_price, failure_message) {
                        (Some(price), None) => Some(Ok(OrderFulfillment::new(price))),
                        (None, Some(message)) => Some(Err(message)),
                        (None, None) => None,
                        (Some(_), Some(_)) => unreachable!(),
                    },
                    row.try_get("submission_created_at")?,
                ),
            ))
        })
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

const fn serialize_order_type(order_type: OrderType) -> (&'static str, Option<Decimal>) {
    match order_type {
        OrderType::Market => ("market", None),
        OrderType::Limit { price } => ("limit", Some(price)),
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
