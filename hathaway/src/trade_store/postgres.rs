//! A PostgreSQL trade store.

use super::StoreError;
use crate::{
    ContractId, Order, OrderFulfillment, OrderSide, OrderType, OrderValue, trade_store::TradeStore,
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
    async fn update_order_result(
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

    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError> {
        debug!(%from, %to, "fetching orders");

        sqlx::query(
            "select orders.id, orders.contract_id, orders.buy, \
             limit_orders.price as limit_price, orders.quantity, orders.created_at \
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

    async fn create_order(&self, order_value: &OrderValue) -> Result<Order, StoreError> {
        debug!(contract_id = %order_value.contract_id(), "creating order");

        let mut transaction = self.pool.begin().await?;

        let order_row = sqlx::query(
            "insert into orders (contract_id, buy, quantity) \
             values ($1, $2, $3) \
             returning id, created_at",
        )
        .bind(order_value.contract_id().value() as i32)
        .bind(order_value.side() == OrderSide::Buy)
        .bind(order_value.quantity())
        .fetch_one(&mut *transaction)
        .await?;

        let order = Order::restore(
            order_row.try_get("id")?,
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            order_row.try_get("created_at")?,
        );

        if let OrderType::Limit { price } = order.r#type() {
            sqlx::query("insert into limit_orders (order_id, price) values ($1, $2)")
                .bind(order.id())
                .bind(price)
                .execute(&mut *transaction)
                .await?;
        }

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
            row.try_get("created_at")?,
        ))
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::*;
    use crate::{ContractStore, ContractValue, OrderFulfillment, PostgresContractStore};

    async fn create_pool() -> PgPool {
        let pool = PgPool::connect(&std::env::var("POSTGRES_URL").unwrap())
            .await
            .unwrap();
        sqlx::migrate!("migrations/postgres")
            .run(&pool)
            .await
            .unwrap();
        pool
    }

    async fn create_contract(pool: &PgPool) -> ContractId {
        let symbol = Uuid::now_v7().simple().to_string().to_uppercase();
        PostgresContractStore::new(pool.clone())
            .create(&ContractValue::new(symbol, "USD".into(), "SMART".into()))
            .await
            .unwrap()
            .id()
    }

    async fn database_time(pool: &PgPool) -> DateTime<Utc> {
        sqlx::query_scalar::<_, DateTime<Utc>>("select now()")
            .fetch_one(pool)
            .await
            .unwrap()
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
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let before = database_time(&store.pool).await;

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        assert_eq!(order.contract_id(), contract_id);
        assert_eq!(order.side(), OrderSide::Buy);
        assert_eq!(order.quantity(), Decimal::new(10, 0));

        let orders = store
            .orders(before, database_time(&store.pool).await)
            .await
            .unwrap();

        assert!(orders.iter().any(|other| other.id() == order.id()));
    }

    #[tokio::test]
    async fn create_limit_order() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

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
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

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
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        store
            .update_order_result(order.id(), &Err("broker error".into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn query_order_results_with_fulfillment() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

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

        let before = database_time(&store.pool).await;

        store
            .update_order_result(
                order.id(),
                &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
            )
            .await
            .unwrap();

        let submissions = store
            .order_results(before, database_time(&store.pool).await)
            .await
            .unwrap();

        assert!(submissions.iter().any(|(other, result)| {
            other.id() == order.id() && result == &Ok(OrderFulfillment::new(Decimal::new(15050, 2)))
        }));
    }

    #[tokio::test]
    async fn query_order_results_with_failure() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        let before = database_time(&store.pool).await;

        store
            .update_order_result(order.id(), &Err("insufficient funds".into()))
            .await
            .unwrap();

        let submissions = store
            .order_results(before, database_time(&store.pool).await)
            .await
            .unwrap();

        assert!(submissions.iter().any(|(other, result)| {
            other.id() == order.id() && result == &Err("insufficient funds".into())
        }));
    }

    #[tokio::test]
    async fn query_order_result_pending() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        let (queried, result) = store.order_result(order.id()).await.unwrap().unwrap();

        assert_eq!(queried.id(), order.id());
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn query_order_result_fulfilled() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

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
        let pool = create_pool().await;
        let store = PostgresTradeStore::new(pool);

        assert!(store.order_result(Uuid::now_v7()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn query_order_result_with_conflicting_records_fails() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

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

    #[tokio::test]
    async fn query_orders_includes_sell_side() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let before = database_time(&store.pool).await;

        let order = store
            .create_order(&OrderValue::new(
                contract_id,
                OrderSide::Sell,
                OrderType::Market,
                Decimal::new(3, 0),
            ))
            .await
            .unwrap();

        let orders = store
            .orders(before, database_time(&store.pool).await)
            .await
            .unwrap();

        assert!(
            orders
                .iter()
                .any(|other| other.id() == order.id() && other.side() == OrderSide::Sell)
        );
    }
}
