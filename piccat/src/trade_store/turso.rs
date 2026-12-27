//! A Turso trade store.

use super::{OrderSubmission, TradeStore};
use crate::{ClientId, ClientIdError};
use alloc::sync::Arc;
use async_trait::async_trait;
use jiff::Timestamp;
use piccat_core::{
    AccountId, ContractId, Order, OrderFulfillment, OrderSide, OrderType, OrderValue, TimeInForce,
    Timer,
    store::{
        StoreError,
        turso::{
            connect, format_timestamp, integer_column, optional_text_column, parse_timestamp,
            text_column,
        },
    },
};
use tracing::{debug, warn};
use turso::{
    Database, Row,
    transaction::{Transaction, TransactionBehavior},
};
use uuid::Uuid;

/// A trade store by Turso.
pub struct TursoTradeStore {
    database: Database,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl TursoTradeStore {
    /// Creates a store.
    pub fn new(database: Database, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { database, timer }
    }
}

#[async_trait]
impl TradeStore for TursoTradeStore {
    async fn update_order_result(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<bool, StoreError> {
        let connection = connect(&self.database)?;
        let now = format_timestamp(self.timer.now().await);

        match result {
            Ok(fulfillment) => {
                debug!(%order_id, "inserting order fulfillment");

                let existing = connection
                    .query(
                        "select price, quantity, commission_amount, commission_currency, created_at \
                         from order_fulfillments \
                         where order_id = ?1",
                        [order_id.to_string()],
                    )
                    .await?
                    .next()
                    .await?;

                connection
                    .execute(
                        "insert into order_fulfillments \
                             (order_id, price, quantity, commission_amount, commission_currency, \
                              created_at) \
                         values (?1, ?2, ?3, ?4, ?5, ?6) \
                         on conflict (order_id) do update set \
                             price = excluded.price, \
                             quantity = excluded.quantity, \
                             commission_amount = excluded.commission_amount, \
                             commission_currency = excluded.commission_currency, \
                             created_at = excluded.created_at",
                        (
                            order_id.to_string(),
                            fulfillment.price().to_string(),
                            fulfillment.quantity().to_string(),
                            fulfillment.commission().to_string(),
                            fulfillment.commission_currency().to_string(),
                            now,
                        ),
                    )
                    .await?;

                Ok(if let Some(row) = existing {
                    warn!(
                        %order_id,
                        price = text_column(&row, 0)?,
                        quantity = text_column(&row, 1)?,
                        commission_amount = text_column(&row, 2)?,
                        commission_currency = text_column(&row, 3)?,
                        created_at = text_column(&row, 4)?,
                        "order fulfillment overwritten",
                    );

                    false
                } else {
                    true
                })
            }
            Err(message) => {
                debug!(%order_id, "inserting order failure");

                let existing = connection
                    .query(
                        "select message, created_at \
                         from order_failures \
                         where order_id = ?1",
                        [order_id.to_string()],
                    )
                    .await?
                    .next()
                    .await?;

                connection
                    .execute(
                        "insert into order_failures (order_id, message, created_at) \
                         values (?1, ?2, ?3) \
                         on conflict (order_id) do update set \
                             message = excluded.message, \
                             created_at = excluded.created_at",
                        (order_id.to_string(), message.clone(), now),
                    )
                    .await?;

                Ok(if let Some(row) = existing {
                    warn!(
                        %order_id,
                        message = text_column(&row, 0)?,
                        created_at = text_column(&row, 1)?,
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

        let connection = connect(&self.database)?;
        let mut rows = connection
            .query(
                "select orders.id, orders.contract_id, orders.buy, \
                     limit_orders.price as limit_price, orders.quantity, \
                     orders.time_in_force, orders.created_at \
                 from orders \
                 left join limit_orders on limit_orders.order_id = orders.id \
                 where orders.created_at between ?1 and ?2 and orders.account = ?3 \
                 order by orders.created_at",
                (
                    format_timestamp(from),
                    format_timestamp(to),
                    i64::from(account.value()),
                ),
            )
            .await?;

        let mut orders = vec![];

        while let Some(row) = rows.next().await? {
            orders.push(order_from_row(&row)?);
        }

        Ok(orders)
    }

    async fn order_results(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
        debug!(%from, %to, %account, "fetching concluded order results");

        let connection = connect(&self.database)?;
        let mut rows = connection
            .query(
                "select \
                     orders.id, \
                     orders.contract_id, \
                     orders.buy, \
                     limit_orders.price as limit_price, \
                     orders.quantity, \
                     orders.time_in_force, \
                     orders.created_at, \
                     order_fulfillments.price as fulfillment_price, \
                     order_fulfillments.quantity as fulfillment_quantity, \
                     order_fulfillments.commission_amount as fulfillment_commission_amount, \
                     order_fulfillments.commission_currency \
                         as fulfillment_commission_currency, \
                     order_failures.message as failure_message \
                 from orders \
                 left join limit_orders on limit_orders.order_id = orders.id \
                 left join order_fulfillments on order_fulfillments.order_id = orders.id \
                 left join order_failures on order_failures.order_id = orders.id \
                 where (order_fulfillments.created_at between ?1 and ?2 \
                    or order_failures.created_at between ?1 and ?2) \
                    and orders.account = ?3 \
                 order by coalesce(order_fulfillments.created_at, order_failures.created_at)",
                (
                    format_timestamp(from),
                    format_timestamp(to),
                    i64::from(account.value()),
                ),
            )
            .await?;

        let mut results = vec![];

        while let Some(row) = rows.next().await? {
            if let Some(result) = order_result_from_row(&row)? {
                results.push((order_from_row(&row)?, result));
            }
        }

        Ok(results)
    }

    async fn order_result(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError> {
        debug!(%order_id, %account, "fetching order result by ID");

        let connection = connect(&self.database)?;
        let mut rows = connection
            .query(
                "select \
                     orders.id, \
                     orders.contract_id, \
                     orders.buy, \
                     limit_orders.price as limit_price, \
                     orders.quantity, \
                     orders.time_in_force, \
                     orders.created_at, \
                     order_fulfillments.price as fulfillment_price, \
                     order_fulfillments.quantity as fulfillment_quantity, \
                     order_fulfillments.commission_amount as fulfillment_commission_amount, \
                     order_fulfillments.commission_currency \
                         as fulfillment_commission_currency, \
                     order_failures.message as failure_message \
                 from orders \
                 left join limit_orders on limit_orders.order_id = orders.id \
                 left join order_fulfillments on order_fulfillments.order_id = orders.id \
                 left join order_failures on order_failures.order_id = orders.id \
                 where orders.id = ?1 and orders.account = ?2",
                (order_id.to_string(), i64::from(account.value())),
            )
            .await?;

        match rows.next().await? {
            Some(row) => Ok(Some((order_from_row(&row)?, order_result_from_row(&row)?))),
            None => Ok(None),
        }
    }

    async fn order_submission(
        &self,
        order_id: Uuid,
    ) -> Result<Option<OrderSubmission>, StoreError> {
        debug!(%order_id, "fetching order submission");

        connect(&self.database)?
            .query(
                "select \
                     orders.id, \
                     orders.contract_id, \
                     orders.buy, \
                     limit_orders.price as limit_price, \
                     orders.quantity, \
                     orders.time_in_force, \
                     orders.created_at, \
                     order_actions.rationale, \
                     orders.client, \
                     orders.account \
                 from orders \
                 join order_actions on order_actions.order_id = orders.id \
                 left join limit_orders on limit_orders.order_id = orders.id \
                 where orders.id = ?1",
                [order_id.to_string()],
            )
            .await?
            .next()
            .await?
            .map(|row| {
                Ok(OrderSubmission::new(
                    order_from_row(&row)?,
                    text_column(&row, 7)?,
                    text_column(&row, 8)?
                        .parse()
                        .map_err(|error: ClientIdError| StoreError::new(error))?,
                    AccountId::new(integer_column(&row, 9)?.try_into()?),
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
        debug!(order_id = %id, contract_id = %order_value.contract_id(), %account, "creating order");

        let order = Order::new(
            id,
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            order_value.time_in_force(),
            self.timer.now().await,
        );

        let mut connection = connect(&self.database)?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        if transaction
            .execute(
                "insert into orders \
                     (id, contract_id, buy, quantity, time_in_force, client, account, created_at) \
                 values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
                 on conflict (id) do nothing",
                (
                    order.id().to_string(),
                    i64::from(order.contract_id().value()),
                    order.side() == OrderSide::Buy,
                    order.quantity().to_string(),
                    order.time_in_force().to_string(),
                    client.to_string(),
                    i64::from(account.value()),
                    format_timestamp(order.created_at()),
                ),
            )
            .await?
            == 0
        {
            transaction.rollback().await?;

            return Ok(None);
        }

        if let OrderType::Limit { price } = order.r#type() {
            transaction
                .execute(
                    "insert into limit_orders (order_id, price) values (?1, ?2)",
                    (order.id().to_string(), price.to_string()),
                )
                .await?;
        }

        transaction
            .execute(
                "insert into order_actions (order_id, rationale) values (?1, ?2)",
                (order.id().to_string(), rationale.to_owned()),
            )
            .await?;

        transaction.commit().await?;

        Ok(Some(order))
    }
}

fn order_from_row(row: &Row) -> Result<Order, StoreError> {
    Ok(Order::new(
        text_column(row, 0)?
            .parse()
            .map_err(|error| StoreError::new(format!("invalid order id: {error}")))?,
        ContractId::new(integer_column(row, 1)? as u32),
        if integer_column(row, 2)? == 0 {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        },
        match optional_text_column(row, 3)? {
            Some(price) => OrderType::Limit {
                price: price.parse()?,
            },
            None => OrderType::Market,
        },
        text_column(row, 4)?.parse()?,
        text_column(row, 5)?.parse::<TimeInForce>()?,
        parse_timestamp(&text_column(row, 6)?)?,
    ))
}

fn order_result_from_row(
    row: &Row,
) -> Result<Option<Result<OrderFulfillment, String>>, StoreError> {
    match (
        optional_text_column(row, 7)?,
        optional_text_column(row, 11)?,
    ) {
        (Some(price), failure) => {
            if let Some(error) = failure {
                warn!(
                    order_id = text_column(row, 0)?,
                    %error,
                    price,
                    "both order fulfillment and failure found",
                );
            }

            Ok(Some(Ok(OrderFulfillment::new(
                price.parse()?,
                text_column(row, 8)?.parse()?,
                text_column(row, 9)?.parse()?,
                text_column(row, 10)?.parse()?,
            ))))
        }
        (None, Some(message)) => Ok(Some(Err(message))),
        (None, None) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::trade_store_tests, *};
    use crate::{TursoContractStore, store::turso::create_test_database};
    use piccat_core::ClockTimer;

    trade_store_tests!({
        let database = create_test_database().await;
        (
            TursoContractStore::new(database.clone()),
            TursoTradeStore::new(database, Arc::new(ClockTimer::new())),
        )
    });
}
