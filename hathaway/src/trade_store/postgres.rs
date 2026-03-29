//! A PostgreSQL trade store.

use super::StoreError;
use crate::{
    Order, OrderFulfillment, OrderSide, OrderSubmission, OrderType, TradeDecision,
    trade_store::TradeStore,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row, postgres::PgRow};
use tracing::debug;
use uuid::Uuid;

/// A trade store backed by PostgreSQL.
#[derive(Debug)]
pub struct PostgresTradeStore {
    pool: PgPool,
}

impl PostgresTradeStore {
    /// Creates a store.
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl TradeStore for PostgresTradeStore {
    async fn create_order_submission(
        &self,
        submission: &OrderSubmission,
    ) -> Result<(), StoreError> {
        debug!(order_id = %submission.order_id(), "recording order submission");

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
                debug!(%order_id, "recording order fulfillment");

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
                debug!(%order_id, "recording order failure");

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
        debug!(actions = decision.actions().len(), "recording decision",);

        let mut transaction = self.pool.begin().await?;

        let row = sqlx::query(
            "insert into decisions (market_outlook, risk_assessment) values ($1, $2) returning id",
        )
        .bind(decision.market_outlook())
        .bind(decision.risk_assessment())
        .fetch_one(&mut *transaction)
        .await?;

        for action in decision.actions() {
            let order = action.order();

            sqlx::query(
                "insert into orders (id, contract_id, side, quantity, created_at) \
                 values ($1, (select id from contracts where symbol = $2 limit 1), $3, $4, $5)",
            )
            .bind(order.id())
            .bind(order.symbol())
            .bind(serialize_order_side(order.side()))
            .bind(order.quantity())
            .bind(order.created_at())
            .execute(&mut *transaction)
            .await?;

            if let OrderType::Limit { price } = order.r#type() {
                sqlx::query("insert into limit_orders (order_id, price) values ($1, $2)")
                    .bind(order.id())
                    .bind(price)
                    .execute(&mut *transaction)
                    .await?;
            }

            sqlx::query(
                "insert into trade_actions (decision_id, order_id, rationale, confidence)
                 values ($1, $2, $3, $4)",
            )
            .bind(row.try_get::<Uuid, _>("id")?)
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
        debug!(%from, %to, "fetching orders");

        sqlx::query(
            "select orders.id, contracts.symbol, orders.side, \
             limit_orders.price as limit_price, orders.quantity, orders.created_at \
             from orders \
             join contracts on contracts.id = orders.contract_id \
             left join limit_orders on limit_orders.order_id = orders.id \
             where orders.created_at between $1 and $2 \
             order by orders.created_at",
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
        debug!(%from, %to, "fetching concluded order submissions");

        sqlx::query(
            "select \
                 orders.id, \
                 contracts.symbol, \
                 orders.side, \
                 limit_orders.price as limit_price, \
                 orders.quantity, \
                 orders.created_at, \
                 order_submissions.order_id, \
                 order_fulfillments.price as fulfillment_price, \
                 order_failures.message as failure_message, \
                 order_submissions.created_at as submission_created_at \
             from order_submissions \
             join orders on orders.id = order_submissions.order_id \
             join contracts on contracts.id = orders.contract_id \
             left join limit_orders on limit_orders.order_id = orders.id \
             left join order_fulfillments on order_fulfillments.order_id = order_submissions.order_id \
             left join order_failures on order_failures.order_id = order_submissions.order_id \
             where order_fulfillments.created_at between $1 and $2 \
                or order_failures.created_at between $1 and $2 \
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
                row.try_into()?,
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
            match row.try_get::<Option<Decimal>, _>("limit_price")? {
                Some(price) => OrderType::Limit { price },
                None => OrderType::Market,
            },
            row.try_get("quantity")?,
            row.try_get("created_at")?,
        ))
    }
}

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::new(error)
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
        other => Err(StoreError::new(format!("unknown order side: {other}"))),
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
