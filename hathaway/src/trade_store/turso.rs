//! A Turso trade store.

use super::TradeStore;
use crate::{
    BrokerKind, ContractId, ExternalOrder, Order, OrderFulfillment, OrderSide, OrderType,
    OrderValue, TimeInForce,
    store::{
        StoreError,
        turso::{
            format_timestamp, integer_column, optional_text_column, parse_timestamp, text_column,
        },
    },
    timer::Timer,
};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use turso::{
    Database, Row,
    transaction::{Transaction, TransactionBehavior},
};
use uuid::Uuid;

/// A trade store backed by Turso.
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
    async fn create_external_order(
        &self,
        order_id: Uuid,
        broker: BrokerKind,
        external_order: &ExternalOrder,
    ) -> Result<(), StoreError> {
        self.database
            .connect()?
            .execute(
                "insert into external_orders \
                     (order_id, broker, external_id, metadata, created_at) \
                 values (?1, ?2, ?3, ?4, ?5)",
                (
                    order_id.to_string(),
                    broker.to_string(),
                    external_order.id().to_owned(),
                    serde_json::to_string(external_order.metadata())?,
                    format_timestamp(self.timer.now().await),
                ),
            )
            .await?;

        Ok(())
    }

    async fn external_order(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(BrokerKind, ExternalOrder)>, StoreError> {
        let connection = self.database.connect()?;
        let mut rows = connection
            .query(
                "select broker, external_id, metadata \
                 from external_orders where order_id = ?1",
                [order_id.to_string()],
            )
            .await?;

        Ok(if let Some(row) = rows.next().await? {
            Some((
                text_column(&row, 0)?.parse::<BrokerKind>()?,
                ExternalOrder::new(
                    text_column(&row, 1)?,
                    serde_json::from_str(&text_column(&row, 2)?)?,
                ),
            ))
        } else {
            None
        })
    }

    async fn update_order_result(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<(), StoreError> {
        let connection = self.database.connect()?;
        let now = format_timestamp(self.timer.now().await);

        match result {
            Ok(fulfillment) => {
                connection
                    .execute(
                        "insert into order_fulfillments (order_id, price, created_at) \
                         values (?1, ?2, ?3)",
                        (order_id.to_string(), fulfillment.price().to_string(), now),
                    )
                    .await?;
            }
            Err(message) => {
                connection
                    .execute(
                        "insert into order_failures (order_id, message, created_at) \
                         values (?1, ?2, ?3)",
                        (order_id.to_string(), message.clone(), now),
                    )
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
        let connection = self.database.connect()?;
        let mut rows = connection
            .query(
                "select orders.id, orders.contract_id, orders.buy, \
                     limit_orders.price as limit_price, orders.quantity, \
                     orders.time_in_force, orders.paper, orders.created_at \
                 from orders \
                 left join limit_orders on limit_orders.order_id = orders.id \
                 where orders.created_at between ?1 and ?2 \
                 order by orders.created_at",
                (format_timestamp(from), format_timestamp(to)),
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
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
        let connection = self.database.connect()?;
        let mut rows = connection
            .query(
                "select \
                     orders.id, \
                     orders.contract_id, \
                     orders.buy, \
                     limit_orders.price as limit_price, \
                     orders.quantity, \
                     orders.time_in_force, \
                     orders.paper, \
                     orders.created_at, \
                     order_fulfillments.price as fulfillment_price, \
                     order_failures.message as failure_message \
                 from orders \
                 left join limit_orders on limit_orders.order_id = orders.id \
                 left join order_fulfillments on order_fulfillments.order_id = orders.id \
                 left join order_failures on order_failures.order_id = orders.id \
                 where order_fulfillments.created_at between ?1 and ?2 \
                    or order_failures.created_at between ?1 and ?2 \
                 order by coalesce(order_fulfillments.created_at, order_failures.created_at)",
                (format_timestamp(from), format_timestamp(to)),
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
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError> {
        let connection = self.database.connect()?;
        let mut rows = connection
            .query(
                "select \
                     orders.id, \
                     orders.contract_id, \
                     orders.buy, \
                     limit_orders.price as limit_price, \
                     orders.quantity, \
                     orders.time_in_force, \
                     orders.paper, \
                     orders.created_at, \
                     order_fulfillments.price as fulfillment_price, \
                     order_failures.message as failure_message \
                 from orders \
                 left join limit_orders on limit_orders.order_id = orders.id \
                 left join order_fulfillments on order_fulfillments.order_id = orders.id \
                 left join order_failures on order_failures.order_id = orders.id \
                 where orders.id = ?1",
                [order_id.to_string()],
            )
            .await?;

        match rows.next().await? {
            Some(row) => Ok(Some((order_from_row(&row)?, order_result_from_row(&row)?))),
            None => Ok(None),
        }
    }

    async fn create_order(
        &self,
        order_value: &OrderValue,
        rationale: &str,
        paper: bool,
    ) -> Result<Order, StoreError> {
        let order = Order::restore(
            Uuid::now_v7(),
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            order_value.time_in_force(),
            paper,
            self.timer.now().await,
        );

        let mut connection = self.database.connect()?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        transaction
            .execute(
                "insert into orders \
                     (id, contract_id, buy, quantity, time_in_force, paper, created_at) \
                 values (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                (
                    order.id().to_string(),
                    i64::from(order.contract_id().value()),
                    order.side() == OrderSide::Buy,
                    order.quantity().to_string(),
                    order.time_in_force().to_string(),
                    paper,
                    format_timestamp(order.created_at()),
                ),
            )
            .await?;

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

        Ok(order)
    }
}

fn order_from_row(row: &Row) -> Result<Order, StoreError> {
    Ok(Order::restore(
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
        integer_column(row, 6)? != 0,
        parse_timestamp(&text_column(row, 7)?)?,
    ))
}

fn order_result_from_row(
    row: &Row,
) -> Result<Option<Result<OrderFulfillment, String>>, StoreError> {
    match (optional_text_column(row, 8)?, optional_text_column(row, 9)?) {
        (Some(price), None) => Ok(Some(Ok(OrderFulfillment::new(price.parse()?)))),
        (None, Some(message)) => Ok(Some(Err(message))),
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(StoreError::new("both order fulfillment and failure found")),
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::trade_store_tests, *};
    use crate::{ClockTimer, TursoContractStore, store::turso::create_test_database};

    trade_store_tests!({
        let database = create_test_database().await;
        (
            TursoContractStore::new(database.clone()),
            TursoTradeStore::new(database, Arc::new(ClockTimer::new())),
        )
    });
}
