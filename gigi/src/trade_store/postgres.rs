//! A PostgreSQL trade store.

use super::StoreError;
use crate::trade_store::TradeStore;
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{
    ContractId, Order, OrderFulfillment, OrderSide, OrderType, OrderValue, TimeInForce, Timer,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row, postgres::PgRow};
use tracing::{debug, warn};
use uuid::Uuid;

/// A trade store by PostgreSQL.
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
    async fn update_order_result(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<bool, StoreError> {
        let now = self.timer.now().await;

        match result {
            Ok(fulfillment) => {
                debug!(%order_id, "inserting order fulfillment");

                let existing = sqlx::query(
                    "select price, quantity, commission_amount, \
                            commission_currency::text as commission_currency, created_at \
                     from order_fulfillments \
                     where order_id = $1",
                )
                .bind(order_id)
                .fetch_optional(&self.pool)
                .await?;

                sqlx::query(
                    "insert into order_fulfillments \
                         (order_id, price, quantity, commission_amount, commission_currency, \
                          created_at) \
                     values ($1, $2, $3, $4, $5::currency, $6) \
                     on conflict (order_id) do update set \
                         price = excluded.price, \
                         quantity = excluded.quantity, \
                         commission_amount = excluded.commission_amount, \
                         commission_currency = excluded.commission_currency, \
                         created_at = excluded.created_at",
                )
                .bind(order_id)
                .bind(fulfillment.price())
                .bind(fulfillment.quantity())
                .bind(fulfillment.commission())
                .bind(fulfillment.commission_currency().to_string())
                .bind(now)
                .execute(&self.pool)
                .await?;

                Ok(if let Some(row) = existing {
                    warn!(
                        %order_id,
                        price = %row.try_get::<Decimal, _>("price")?,
                        quantity = %row.try_get::<Decimal, _>("quantity")?,
                        commission_amount = %row.try_get::<Decimal, _>("commission_amount")?,
                        commission_currency =
                            row.try_get::<String, _>("commission_currency")?,
                        created_at = %row.try_get::<DateTime<Utc>, _>("created_at")?,
                        "order fulfillment overwritten",
                    );

                    false
                } else {
                    true
                })
            }
            Err(message) => {
                debug!(%order_id, "inserting order failure");

                let existing = sqlx::query(
                    "select message, created_at \
                     from order_failures \
                     where order_id = $1",
                )
                .bind(order_id)
                .fetch_optional(&self.pool)
                .await?;

                sqlx::query(
                    "insert into order_failures (order_id, message, created_at) \
                     values ($1, $2, $3) \
                     on conflict (order_id) do update set \
                         message = excluded.message, \
                         created_at = excluded.created_at",
                )
                .bind(order_id)
                .bind(message)
                .bind(now)
                .execute(&self.pool)
                .await?;

                Ok(if let Some(row) = existing {
                    warn!(
                        %order_id,
                        message = row.try_get::<String, _>("message")?,
                        created_at = %row.try_get::<DateTime<Utc>, _>("created_at")?,
                        "order failure overwritten",
                    );

                    false
                } else {
                    true
                })
            }
        }
    }

    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        account: Uuid,
    ) -> Result<Vec<Order>, StoreError> {
        debug!(%from, %to, %account, "fetching orders");

        sqlx::query(
            "select orders.id, orders.contract_id, orders.buy, \
             limit_orders.price as limit_price, orders.quantity, \
             orders.time_in_force::text, orders.created_at \
             from orders \
             left join limit_orders on limit_orders.order_id = orders.id \
             where orders.created_at between $1 and $2 and orders.account = $3 \
             order by orders.created_at",
        )
        .bind(from)
        .bind(to)
        .bind(account)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(decode_order)
        .collect()
    }

    async fn order_results(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        account: Uuid,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
        debug!(%from, %to, %account, "fetching concluded order results");

        Ok(sqlx::query(
            "select \
                 orders.id, \
                 orders.contract_id, \
                 orders.buy, \
                 limit_orders.price as limit_price, \
                 orders.quantity, \
                 orders.time_in_force::text, \
                 orders.created_at, \
                 order_fulfillments.price as fulfillment_price, \
                 order_fulfillments.quantity as fulfillment_quantity, \
                 order_fulfillments.commission_amount as fulfillment_commission_amount, \
                 order_fulfillments.commission_currency::text \
                     as fulfillment_commission_currency, \
                 order_failures.message as failure_message \
             from orders \
             left join limit_orders on limit_orders.order_id = orders.id \
             left join order_fulfillments on order_fulfillments.order_id = orders.id \
             left join order_failures on order_failures.order_id = orders.id \
             where (order_fulfillments.created_at between $1 and $2 \
                or order_failures.created_at between $1 and $2) \
                and orders.account = $3 \
             order by coalesce(order_fulfillments.created_at, order_failures.created_at)",
        )
        .bind(from)
        .bind(to)
        .bind(account)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(|row| Ok((decode_order(row)?, order_result_from_row(row)?)))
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
                 orders.created_at, \
                 order_fulfillments.price as fulfillment_price, \
                 order_fulfillments.quantity as fulfillment_quantity, \
                 order_fulfillments.commission_amount as fulfillment_commission_amount, \
                 order_fulfillments.commission_currency::text \
                     as fulfillment_commission_currency, \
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
            Some(row) => Ok(Some((decode_order(&row)?, order_result_from_row(&row)?))),
            None => Ok(None),
        }
    }

    async fn order_result_for_account(
        &self,
        order_id: Uuid,
        account: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError> {
        debug!(%order_id, %account, "fetching order result by ID for account");

        let row = sqlx::query(
            "select \
                 orders.id, \
                 orders.contract_id, \
                 orders.buy, \
                 limit_orders.price as limit_price, \
                 orders.quantity, \
                 orders.time_in_force::text, \
                 orders.created_at, \
                 order_fulfillments.price as fulfillment_price, \
                 order_fulfillments.quantity as fulfillment_quantity, \
                 order_fulfillments.commission_amount as fulfillment_commission_amount, \
                 order_fulfillments.commission_currency::text \
                     as fulfillment_commission_currency, \
                 order_failures.message as failure_message \
             from orders \
             left join limit_orders on limit_orders.order_id = orders.id \
             left join order_fulfillments on order_fulfillments.order_id = orders.id \
             left join order_failures on order_failures.order_id = orders.id \
             where orders.id = $1 and orders.account = $2",
        )
        .bind(order_id)
        .bind(account)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some(row) => Ok(Some((decode_order(&row)?, order_result_from_row(&row)?))),
            None => Ok(None),
        }
    }

    async fn create_order(
        &self,
        order_value: &OrderValue,
        rationale: &str,
        account: Uuid,
    ) -> Result<Order, StoreError> {
        debug!(contract_id = %order_value.contract_id(), %account, "creating order");

        let created_at = self.timer.now().await;
        let mut transaction = self.pool.begin().await?;

        let order_row = sqlx::query(
            "insert into orders \
                 (contract_id, buy, quantity, time_in_force, account, created_at) \
             values ($1, $2, $3, $4::time_in_force, $5, $6) \
             returning id",
        )
        .bind(order_value.contract_id().value() as i32)
        .bind(order_value.side() == OrderSide::Buy)
        .bind(order_value.quantity())
        .bind(order_value.time_in_force().to_string())
        .bind(account)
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
        (Some(price), failure) => {
            if let Some(error) = failure {
                warn!(
                    order_id = %row.try_get::<Uuid, _>("id")?,
                    %error,
                    %price,
                    "both order fulfillment and failure found",
                );
            }

            Ok(Some(Ok(OrderFulfillment::new(
                price,
                row.try_get("fulfillment_quantity")?,
                row.try_get("fulfillment_commission_amount")?,
                row.try_get::<String, _>("fulfillment_commission_currency")?
                    .parse()?,
            ))))
        }
        (None, Some(message)) => Ok(Some(Err(message))),
        (None, None) => Ok(None),
    }
}

fn decode_order(row: &PgRow) -> Result<Order, StoreError> {
    Ok(Order::restore(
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
        row.try_get("created_at")?,
    ))
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::trade_store_tests, *};
    use crate::{PostgresContractStore, postgres_test::create_pool};
    use mafty::ClockTimer;

    trade_store_tests!({
        let pool = create_pool().await;
        (
            PostgresContractStore::new(pool.clone()),
            PostgresTradeStore::new(pool, Arc::new(ClockTimer::new())),
        )
    });
}
