//! A PostgreSQL trade store.

use super::StoreError;
use crate::{
    AccountId, ClientId,
    trade_store::{OrderSubmission, TradeStore},
};
use alloc::sync::Arc;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use jiff::Timestamp;
use piccat_core::{
    ContractId, Order, OrderFulfillment, OrderSide, OrderType, OrderValue, TimeInForce, Timer,
};
use rust_decimal::Decimal;
use tokio_postgres::Row;
use tracing::{debug, warn};
use uuid::Uuid;

/// A trade store by PostgreSQL.
pub struct PostgresTradeStore {
    pool: Pool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresTradeStore {
    /// Creates a store.
    pub fn new(pool: Pool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl TradeStore for PostgresTradeStore {
    async fn update_order_outcome(
        &self,
        order_id: Uuid,
        outcome: &Result<OrderFulfillment, String>,
    ) -> Result<bool, StoreError> {
        let now = self.timer.now().await;
        let client = self.pool.get().await?;

        match outcome {
            Ok(fulfillment) => {
                debug!(%order_id, "inserting order fulfillment");

                let existing = client
                    .query_opt(
                        &client
                            .prepare_cached(
                                "select price, quantity, commission_amount, \
                                        commission_currency::text as commission_currency, created_at \
                                 from order_fulfillments \
                                 where order_id = $1",
                            )
                            .await?,
                        &[&order_id],
                    )
                    .await?;

                client
                    .execute(
                        &client
                            .prepare_cached(
                                "insert into order_fulfillments \
                                     (order_id, price, quantity, commission_amount, commission_currency, \
                                      created_at) \
                                 values ($1, $2, $3, $4, $5::text::currency, $6) \
                                 on conflict (order_id) do update set \
                                     price = excluded.price, \
                                     quantity = excluded.quantity, \
                                     commission_amount = excluded.commission_amount, \
                                     commission_currency = excluded.commission_currency, \
                                     created_at = excluded.created_at",
                            )
                            .await?,
                        &[
                            &order_id,
                            &fulfillment.price(),
                            &fulfillment.quantity(),
                            &fulfillment.commission(),
                            &fulfillment.commission_currency().to_string(),
                            &now,
                        ],
                    )
                    .await?;

                Ok(if let Some(row) = existing {
                    warn!(
                        %order_id,
                        price = %row.try_get::<_, Decimal>("price")?,
                        quantity = %row.try_get::<_, Decimal>("quantity")?,
                        commission_amount = %row.try_get::<_, Decimal>("commission_amount")?,
                        commission_currency =
                            row.try_get::<_, String>("commission_currency")?,
                        created_at = %row.try_get::<_, Timestamp>("created_at")?,
                        "order fulfillment overwritten",
                    );

                    false
                } else {
                    true
                })
            }
            Err(message) => {
                debug!(%order_id, "inserting order failure");

                let existing = client
                    .query_opt(
                        &client
                            .prepare_cached(
                                "select message, created_at \
                                 from order_failures \
                                 where order_id = $1",
                            )
                            .await?,
                        &[&order_id],
                    )
                    .await?;

                client
                    .execute(
                        &client
                            .prepare_cached(
                                "insert into order_failures (order_id, message, created_at) \
                                 values ($1, $2, $3) \
                                 on conflict (order_id) do update set \
                                     message = excluded.message, \
                                     created_at = excluded.created_at",
                            )
                            .await?,
                        &[&order_id, message, &now],
                    )
                    .await?;

                Ok(if let Some(row) = existing {
                    warn!(
                        %order_id,
                        message = row.try_get::<_, String>("message")?,
                        created_at = %row.try_get::<_, Timestamp>("created_at")?,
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
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<Order>, StoreError> {
        debug!(%from, %to, %account, "fetching orders");

        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select orders.id, orders.contract_id, orders.buy, \
                         limit_orders.price as limit_price, orders.quantity, \
                         orders.time_in_force::text, orders.created_at \
                         from orders \
                         left join limit_orders on limit_orders.order_id = orders.id \
                         where orders.created_at between $1 and $2 and orders.account = $3 \
                         order by orders.created_at",
                    )
                    .await?,
                &[&from, &to, &i16::try_from(account.value())?],
            )
            .await?
            .iter()
            .map(decode_order)
            .collect()
    }

    async fn order_outcomes(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
        debug!(%from, %to, %account, "fetching order outcomes");

        let client = self.pool.get().await?;

        Ok(client
            .query(
                &client
                    .prepare_cached(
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
                    .await?,
                &[&from, &to, &i16::try_from(account.value())?],
            )
            .await?
            .iter()
            .map(|row| Ok((decode_order(row)?, order_outcome_from_row(row)?)))
            .collect::<Result<Vec<_>, StoreError>>()?
            .into_iter()
            .filter_map(|(order, outcome)| outcome.map(|outcome| (order, outcome)))
            .collect())
    }

    async fn order_outcome(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError> {
        debug!(%order_id, %account, "fetching order outcome by ID");

        let client = self.pool.get().await?;
        let row = client
            .query_opt(
                &client
                    .prepare_cached(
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
                    .await?,
                &[&order_id, &i16::try_from(account.value())?],
            )
            .await?;

        match row {
            Some(row) => Ok(Some((decode_order(&row)?, order_outcome_from_row(&row)?))),
            None => Ok(None),
        }
    }

    async fn order_submission(
        &self,
        order_id: Uuid,
    ) -> Result<Option<OrderSubmission>, StoreError> {
        debug!(%order_id, "fetching order submission");

        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select \
                             orders.id, \
                             orders.contract_id, \
                             orders.buy, \
                             limit_orders.price as limit_price, \
                             orders.quantity, \
                             orders.time_in_force::text, \
                             orders.created_at, \
                             order_actions.rationale, \
                             orders.client, \
                             orders.account \
                         from orders \
                         join order_actions on order_actions.order_id = orders.id \
                         left join limit_orders on limit_orders.order_id = orders.id \
                         where orders.id = $1",
                    )
                    .await?,
                &[&order_id],
            )
            .await?
            .map(|row| {
                Ok(OrderSubmission::new(
                    decode_order(&row)?,
                    row.try_get("rationale")?,
                    row.try_get::<_, String>("client")?.parse::<ClientId>()?,
                    AccountId::new(row.try_get::<_, i16>("account")?.try_into()?),
                ))
            })
            .transpose()
    }

    async fn create_order(
        &self,
        id: Uuid,
        order_value: &OrderValue,
        rationale: &str,
        client: ClientId,
        account: AccountId,
    ) -> Result<Option<Order>, StoreError> {
        debug!(
            order_id = %id,
            contract_id = %order_value.contract_id(),
            %account,
            "creating order",
        );

        let created_at = self.timer.now().await;
        let mut connection = self.pool.get().await?;
        let transaction = connection.transaction().await?;

        let Some(row) = transaction
            .query_opt(
                &transaction
                    .prepare_cached(
                        "insert into orders \
                             (id, contract_id, buy, quantity, time_in_force, client, account, \
                              created_at) \
                         values ($1, $2, $3, $4, $5::text::time_in_force, $6, $7, $8) \
                         on conflict (id) do nothing \
                         returning created_at",
                    )
                    .await?,
                &[
                    &id,
                    &(order_value.contract_id().value() as i32),
                    &(order_value.side() == OrderSide::Buy),
                    &order_value.quantity(),
                    &order_value.time_in_force().to_string(),
                    &client.to_string(),
                    &i16::try_from(account.value())?,
                    &created_at,
                ],
            )
            .await?
        else {
            transaction.rollback().await?;

            return Ok(None);
        };

        let order = Order::new(
            id,
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            order_value.time_in_force(),
            row.try_get("created_at")?,
        );

        if let OrderType::Limit { price } = order.r#type() {
            transaction
                .execute(
                    &transaction
                        .prepare_cached(
                            "insert into limit_orders (order_id, price) values ($1, $2)",
                        )
                        .await?,
                    &[&order.id(), &price],
                )
                .await?;
        }

        transaction
            .execute(
                &transaction
                    .prepare_cached(
                        "insert into order_actions (order_id, rationale) values ($1, $2)",
                    )
                    .await?,
                &[&order.id(), &rationale],
            )
            .await?;

        transaction.commit().await?;

        Ok(Some(order))
    }
}

fn order_outcome_from_row(
    row: &Row,
) -> Result<Option<Result<OrderFulfillment, String>>, StoreError> {
    match (
        row.try_get("fulfillment_price")?,
        row.try_get("failure_message")?,
    ) {
        (Some(price), failure) => {
            if let Some(error) = failure {
                warn!(
                    order_id = %row.try_get::<_, Uuid>("id")?,
                    %error,
                    %price,
                    "both order fulfillment and failure found",
                );
            }

            Ok(Some(Ok(OrderFulfillment::new(
                price,
                row.try_get("fulfillment_quantity")?,
                row.try_get("fulfillment_commission_amount")?,
                row.try_get::<_, String>("fulfillment_commission_currency")?
                    .parse()?,
            ))))
        }
        (None, Some(message)) => Ok(Some(Err(message))),
        (None, None) => Ok(None),
    }
}

fn decode_order(row: &Row) -> Result<Order, StoreError> {
    Ok(Order::new(
        row.try_get("id")?,
        ContractId::new(row.try_get::<_, i32>("contract_id")? as u32),
        if row.try_get::<_, bool>("buy")? {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        },
        match row.try_get::<_, Option<Decimal>>("limit_price")? {
            Some(price) => OrderType::Limit { price },
            None => OrderType::Market,
        },
        row.try_get("quantity")?,
        row.try_get::<_, String>("time_in_force")?
            .parse::<TimeInForce>()?,
        row.try_get("created_at")?,
    ))
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::trade_store_tests, *};
    use crate::{
        PostgresContractStore,
        postgres_test::{create_pool, create_pool_with_accounts},
    };
    use piccat_core::ClockTimer;

    trade_store_tests!({
        let pool = create_pool_with_accounts().await;
        (
            PostgresContractStore::new(pool.clone()),
            PostgresTradeStore::new(pool, Arc::new(ClockTimer::new())),
        )
    });

    #[tokio::test]
    async fn reject_order_for_unknown_account() {
        let pool = create_pool().await;

        assert!(
            PostgresTradeStore::new(pool.clone(), Arc::new(ClockTimer::new()))
                .create_order(
                    Uuid::now_v7(),
                    &OrderValue::new(
                        PostgresContractStore::new(pool)
                            .create(&ContractValue::new(
                                "AAPL".into(),
                                Currency::Usd,
                                "SMART".into(),
                            ))
                            .await
                            .unwrap(),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::ONE,
                        TimeInForce::Day,
                    ),
                    "momentum",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn reject_out_of_range_account() {
        assert!(
            PostgresTradeStore::new(create_pool().await, Arc::new(ClockTimer::new()))
                .order_outcome(Uuid::now_v7(), AccountId::new(32768))
                .await
                .is_err()
        );
    }
}
