//! A Turso trade store.

use super::TradeStore;
use crate::{
    ContractId, Order, OrderFulfillment, OrderSide, OrderType, OrderValue,
    store::{
        StoreError,
        turso::{
            format_timestamp, integer_column, optional_text_column, parse_timestamp, text_column,
        },
    },
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use turso::{
    Database, Row,
    transaction::{Transaction, TransactionBehavior},
};
use uuid::Uuid;

/// A trade store backed by Turso.
#[derive(Clone, Debug)]
pub struct TursoTradeStore {
    database: Database,
}

impl TursoTradeStore {
    /// Creates a store.
    pub const fn new(database: Database) -> Self {
        Self { database }
    }
}

#[async_trait]
impl TradeStore for TursoTradeStore {
    async fn update_order_result(
        &self,
        order_id: Uuid,
        result: &Result<OrderFulfillment, String>,
    ) -> Result<(), StoreError> {
        let connection = self.database.connect()?;

        match result {
            Ok(fulfillment) => {
                connection
                    .execute(
                        "insert into order_fulfillments (order_id, price, created_at) \
                         values (?1, ?2, ?3)",
                        (
                            order_id.to_string(),
                            fulfillment.price().to_string(),
                            format_timestamp(Utc::now()),
                        ),
                    )
                    .await?;
            }
            Err(message) => {
                connection
                    .execute(
                        "insert into order_failures (order_id, message, created_at) \
                         values (?1, ?2, ?3)",
                        (
                            order_id.to_string(),
                            message.clone(),
                            format_timestamp(Utc::now()),
                        ),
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
                     limit_orders.price as limit_price, orders.quantity, orders.created_at \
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

    async fn create_order(&self, order_value: &OrderValue) -> Result<Order, StoreError> {
        let order = Order::restore(
            Uuid::now_v7(),
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            Utc::now(),
        );

        let mut connection = self.database.connect()?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        transaction
            .execute(
                "insert into orders (id, contract_id, buy, quantity, created_at) \
                 values (?1, ?2, ?3, ?4, ?5)",
                (
                    order.id().to_string(),
                    i64::from(order.contract_id().value()),
                    order.side() == OrderSide::Buy,
                    order.quantity().to_string(),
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
        parse_timestamp(&text_column(row, 5)?)?,
    ))
}

fn order_result_from_row(
    row: &Row,
) -> Result<Option<Result<OrderFulfillment, String>>, StoreError> {
    match (optional_text_column(row, 6)?, optional_text_column(row, 7)?) {
        (Some(price), None) => Ok(Some(Ok(OrderFulfillment::new(price.parse()?)))),
        (None, Some(message)) => Ok(Some(Err(message))),
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(StoreError::new("both order fulfillment and failure found")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ContractStore, ContractValue, Currency, TursoContractStore,
        store::turso::create_test_database,
    };
    use rust_decimal::Decimal;

    async fn create_contract(database: &Database) -> ContractId {
        TursoContractStore::new(database.clone())
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap()
            .id()
    }

    fn order_value(contract_id: ContractId) -> OrderValue {
        OrderValue::new(
            contract_id,
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
        )
    }

    #[tokio::test]
    async fn create_and_query_order() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let before = Utc::now();
        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        assert_eq!(order.contract_id(), contract_id);
        assert_eq!(order.side(), OrderSide::Buy);
        assert_eq!(order.quantity(), Decimal::new(10, 0));

        let orders = store.orders(before, Utc::now()).await.unwrap();
        assert!(orders.iter().any(|other| other.id() == order.id()));
    }

    #[tokio::test]
    async fn create_limit_order() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let order = store
            .create_order(&OrderValue::new(
                contract_id,
                OrderSide::Sell,
                OrderType::Limit {
                    price: Decimal::new(200, 0),
                },
                Decimal::new(5, 0),
            ))
            .await
            .unwrap();

        assert_eq!(order.side(), OrderSide::Sell);
        assert_eq!(
            order.r#type(),
            OrderType::Limit {
                price: Decimal::new(200, 0)
            }
        );
    }

    #[tokio::test]
    async fn create_and_fulfill_order() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        store
            .update_order_result(
                order.id(),
                &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn create_and_fail_order() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        store
            .update_order_result(order.id(), &Err("broker error".into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn query_order_results_with_fulfillment() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let order = store
            .create_order(&OrderValue::new(
                contract_id,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(150, 0),
                },
                Decimal::new(10, 0),
            ))
            .await
            .unwrap();

        let before = Utc::now();
        store
            .update_order_result(
                order.id(),
                &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
            )
            .await
            .unwrap();

        let results = store.order_results(before, Utc::now()).await.unwrap();
        assert!(results.iter().any(|(other, result)| {
            other.id() == order.id() && result == &Ok(OrderFulfillment::new(Decimal::new(15050, 2)))
        }));
    }

    #[tokio::test]
    async fn query_order_results_with_failure() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        let before = Utc::now();
        store
            .update_order_result(order.id(), &Err("insufficient funds".into()))
            .await
            .unwrap();

        let results = store.order_results(before, Utc::now()).await.unwrap();
        assert!(results.iter().any(|(other, result)| {
            other.id() == order.id() && result == &Err("insufficient funds".into())
        }));
    }

    #[tokio::test]
    async fn query_order_result_pending() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        let (queried, result) = store.order_result(order.id()).await.unwrap().unwrap();

        assert_eq!(queried.id(), order.id());
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn query_order_result_fulfilled() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();
        store
            .update_order_result(
                order.id(),
                &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
            )
            .await
            .unwrap();

        let (_, result) = store.order_result(order.id()).await.unwrap().unwrap();

        assert_eq!(
            result,
            Some(Ok(OrderFulfillment::new(Decimal::new(15050, 2)))),
        );
    }

    #[tokio::test]
    async fn query_order_result_not_found() {
        let database = create_test_database().await;
        let store = TursoTradeStore::new(database);

        assert!(store.order_result(Uuid::now_v7()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn query_orders_includes_sell_side() {
        let database = create_test_database().await;
        let contract_id = create_contract(&database).await;
        let store = TursoTradeStore::new(database);

        let before = Utc::now();
        let order = store
            .create_order(&OrderValue::new(
                contract_id,
                OrderSide::Sell,
                OrderType::Market,
                Decimal::new(3, 0),
            ))
            .await
            .unwrap();

        let orders = store.orders(before, Utc::now()).await.unwrap();
        assert!(
            orders
                .iter()
                .any(|other| other.id() == order.id() && other.side() == OrderSide::Sell)
        );
    }
}
