//! A PostgreSQL trade store.

use super::StoreError;
use crate::{
    BrokerKind, ContractId, ExternalOrder, Order, OrderFulfillment, OrderSide, OrderType,
    OrderValue, TimeInForce, timer::Timer, trade_store::TradeStore,
};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{PgPool, Row, postgres::PgRow};
use tracing::debug;
use uuid::Uuid;

/// A trade store backed by PostgreSQL.
pub struct PostgresTradeStore {
    pool: PgPool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresTradeStore {
    /// Creates a store.
    pub fn new(pool: PgPool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl TradeStore for PostgresTradeStore {
    async fn create_external_order(
        &self,
        order_id: Uuid,
        broker: BrokerKind,
        external_order: &ExternalOrder,
    ) -> Result<(), StoreError> {
        debug!(
            %order_id,
            %broker,
            external_id = external_order.id(),
            metadata = %external_order.metadata(),
            "creating external order",
        );

        sqlx::query(
            "insert into external_orders (order_id, broker, external_id, metadata, created_at)
             values ($1, $2::broker, $3, $4, $5)",
        )
        .bind(order_id)
        .bind(broker.to_string())
        .bind(external_order.id())
        .bind(external_order.metadata())
        .bind(self.timer.now().await)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn external_order(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(BrokerKind, ExternalOrder)>, StoreError> {
        debug!(%order_id, "fetching external order");

        let row = sqlx::query(
            "select broker::text, external_id, metadata \
             from external_orders where order_id = $1",
        )
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some(row) => Ok(Some((
                row.try_get::<String, _>("broker")?.parse()?,
                ExternalOrder::new(
                    row.try_get("external_id")?,
                    row.try_get::<Value, _>("metadata")?,
                ),
            ))),
            None => Ok(None),
        }
    }

    async fn update_order_result(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<(), StoreError> {
        let now = self.timer.now().await;

        match result {
            Ok(fulfillment) => {
                debug!(%order_id, "creating order fulfillment");

                sqlx::query(
                    "insert into order_fulfillments (order_id, price, created_at)
                     values ($1, $2, $3)",
                )
                .bind(order_id)
                .bind(fulfillment.price())
                .bind(now)
                .execute(&self.pool)
                .await?;
            }
            Err(message) => {
                debug!(%order_id, "creating order failure");

                sqlx::query(
                    "insert into order_failures (order_id, message, created_at)
                     values ($1, $2, $3)",
                )
                .bind(order_id)
                .bind(message)
                .bind(now)
                .execute(&self.pool)
                .await?;
            }
        }

        Ok(())
    }

    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError> {
        debug!(%from, %to, "fetching orders");

        sqlx::query(
            "select orders.id, orders.contract_id, orders.buy, \
             limit_orders.price as limit_price, orders.quantity, \
             orders.time_in_force::text, orders.paper, orders.created_at \
             from orders \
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

    async fn order_results(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
        debug!(%from, %to, "fetching concluded order results");

        Ok(sqlx::query(
            "select \
                 orders.id, \
                 orders.contract_id, \
                 orders.buy, \
                 limit_orders.price as limit_price, \
                 orders.quantity, \
                 orders.time_in_force::text, \
                 orders.paper, \
                 orders.created_at, \
                 order_fulfillments.price as fulfillment_price, \
                 order_failures.message as failure_message \
             from orders \
             left join limit_orders on limit_orders.order_id = orders.id \
             left join order_fulfillments on order_fulfillments.order_id = orders.id \
             left join order_failures on order_failures.order_id = orders.id \
             where order_fulfillments.created_at between $1 and $2 \
                or order_failures.created_at between $1 and $2 \
             order by coalesce(order_fulfillments.created_at, order_failures.created_at)",
        )
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(|row| Ok((row.try_into()?, order_result_from_row(row)?)))
        .collect::<Result<Vec<_>, StoreError>>()?
        .into_iter()
        .filter_map(|(order, result)| result.map(|result| (order, result)))
        .collect())
    }

    async fn order_result(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError> {
        debug!(%order_id, "fetching order result by ID");

        let row = sqlx::query(
            "select \
                 orders.id, \
                 orders.contract_id, \
                 orders.buy, \
                 limit_orders.price as limit_price, \
                 orders.quantity, \
                 orders.time_in_force::text, \
                 orders.paper, \
                 orders.created_at, \
                 order_fulfillments.price as fulfillment_price, \
                 order_failures.message as failure_message \
             from orders \
             left join limit_orders on limit_orders.order_id = orders.id \
             left join order_fulfillments on order_fulfillments.order_id = orders.id \
             left join order_failures on order_failures.order_id = orders.id \
             where orders.id = $1",
        )
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some(row) => Ok(Some((Order::try_from(&row)?, order_result_from_row(&row)?))),
            None => Ok(None),
        }
    }

    async fn create_order(
        &self,
        order_value: &OrderValue,
        rationale: &str,
        paper: bool,
    ) -> Result<Order, StoreError> {
        debug!(contract_id = %order_value.contract_id(), "creating order");

        let created_at = self.timer.now().await;
        let mut transaction = self.pool.begin().await?;

        let order_row = sqlx::query(
            "insert into orders \
                 (contract_id, buy, quantity, time_in_force, paper, created_at) \
             values ($1, $2, $3, $4::time_in_force, $5, $6) \
             returning id",
        )
        .bind(order_value.contract_id().value() as i32)
        .bind(order_value.side() == OrderSide::Buy)
        .bind(order_value.quantity())
        .bind(order_value.time_in_force().to_string())
        .bind(paper)
        .bind(created_at)
        .fetch_one(&mut *transaction)
        .await?;

        let order = Order::restore(
            order_row.try_get("id")?,
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            order_value.time_in_force(),
            paper,
            created_at,
        );

        if let OrderType::Limit { price } = order.r#type() {
            sqlx::query("insert into limit_orders (order_id, price) values ($1, $2)")
                .bind(order.id())
                .bind(price)
                .execute(&mut *transaction)
                .await?;
        }

        sqlx::query("insert into order_actions (order_id, rationale) values ($1, $2)")
            .bind(order.id())
            .bind(rationale)
            .execute(&mut *transaction)
            .await?;

        transaction.commit().await?;

        Ok(order)
    }
}

fn order_result_from_row(
    row: &PgRow,
) -> Result<Option<Result<OrderFulfillment, String>>, StoreError> {
    match (
        row.try_get("fulfillment_price")?,
        row.try_get("failure_message")?,
    ) {
        (Some(price), None) => Ok(Some(Ok(OrderFulfillment::new(price)))),
        (None, Some(message)) => Ok(Some(Err(message))),
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(StoreError::new("both order fulfillment and failure found")),
    }
}

impl TryFrom<&PgRow> for Order {
    type Error = StoreError;

    fn try_from(row: &PgRow) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            row.try_get("id")?,
            ContractId::new(row.try_get::<i32, _>("contract_id")? as u32),
            if row.try_get::<bool, _>("buy")? {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            match row.try_get::<Option<Decimal>, _>("limit_price")? {
                Some(price) => OrderType::Limit { price },
                None => OrderType::Market,
            },
            row.try_get("quantity")?,
            row.try_get::<String, _>("time_in_force")?
                .parse::<TimeInForce>()?,
            row.try_get("paper")?,
            row.try_get("created_at")?,
        ))
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::trade_store_tests, *};
    use crate::{ClockTimer, PostgresContractStore, postgres_test::create_pool};

    trade_store_tests!({
        let pool = create_pool().await;
        (
            PostgresContractStore::new(pool.clone()),
            PostgresTradeStore::new(pool, Arc::new(ClockTimer::new())),
        )
    });

    #[tokio::test]
    async fn query_order_result_with_conflicting_records_fails() {
        let pool = create_pool().await;
        let contract_id = PostgresContractStore::new(pool.clone())
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap()
            .id();
        let store = PostgresTradeStore::new(pool, Arc::new(ClockTimer::new()));

        let order = store
            .create_order(
                &OrderValue::new(
                    contract_id,
                    OrderSide::Buy,
                    OrderType::Market,
                    Decimal::new(10, 0),
                    TimeInForce::FillOrKill,
                ),
                "strong earnings momentum",
                false,
            )
            .await
            .unwrap();

        sqlx::query(
            "insert into order_fulfillments (order_id, price, created_at) \
             values ($1, $2, now())",
        )
        .bind(order.id())
        .bind(Decimal::new(15050, 2))
        .execute(&store.pool)
        .await
        .unwrap();
        sqlx::query(
            "insert into order_failures (order_id, message, created_at) \
             values ($1, $2, now())",
        )
        .bind(order.id())
        .bind("conflict")
        .execute(&store.pool)
        .await
        .unwrap();

        assert!(store.order_result(order.id()).await.is_err());
    }
}
