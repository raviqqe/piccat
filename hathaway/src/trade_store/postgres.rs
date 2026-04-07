//! A PostgreSQL trade store.

use super::StoreError;
use crate::{
    ContractId, Order, OrderFulfillment, OrderSide, OrderSubmission, OrderType, OrderValue,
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

    async fn order_submissions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, OrderSubmission)>, StoreError> {
        debug!(%from, %to, "fetching concluded order submissions");

        sqlx::query(
            "select \
                 orders.id, \
                 orders.contract_id, \
                 orders.buy, \
                 limit_orders.price as limit_price, \
                 orders.quantity, \
                 orders.created_at, \
                 order_submissions.order_id, \
                 order_fulfillments.price as fulfillment_price, \
                 order_failures.message as failure_message, \
                 order_submissions.created_at as submission_created_at \
             from order_submissions \
             join orders on orders.id = order_submissions.order_id \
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

    async fn order_submission(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, OrderSubmission)>, StoreError> {
        debug!(%order_id, "fetching order submission by ID");

        let row = sqlx::query(
            "select \
                 orders.id, \
                 orders.contract_id, \
                 orders.buy, \
                 limit_orders.price as limit_price, \
                 orders.quantity, \
                 orders.created_at, \
                 order_submissions.created_at as submission_created_at, \
                 order_fulfillments.price as fulfillment_price, \
                 order_failures.message as failure_message \
             from orders \
             left join limit_orders on limit_orders.order_id = orders.id \
             left join order_submissions on order_submissions.order_id = orders.id \
             left join order_fulfillments on order_fulfillments.order_id = orders.id \
             left join order_failures on order_failures.order_id = orders.id \
             where orders.id = $1",
        )
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some(row) => {
                let fulfillment_price: Option<Decimal> = row.try_get("fulfillment_price")?;
                let failure_message: Option<String> = row.try_get("failure_message")?;
                let submission_created_at: Option<DateTime<Utc>> =
                    row.try_get("submission_created_at")?;

                Ok(Some((
                    Order::try_from(&row)?,
                    OrderSubmission::restore(
                        order_id,
                        match (fulfillment_price, failure_message) {
                            (Some(price), None) => Some(Ok(OrderFulfillment::new(price))),
                            (None, Some(message)) => Some(Err(message)),
                            (None, None) => None,
                            (Some(_), Some(_)) => unreachable!(),
                        },
                        submission_created_at.unwrap_or_else(Utc::now),
                    ),
                )))
            }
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

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::new(error)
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
    async fn create_and_fulfill_order_submission() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        store
            .create_order_submission(&OrderSubmission::new(order.id()))
            .await
            .unwrap();
        store
            .update_order_submission(
                order.id(),
                &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn create_and_fail_order_submission() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        store
            .create_order_submission(&OrderSubmission::new(order.id()))
            .await
            .unwrap();
        store
            .update_order_submission(order.id(), &Err("broker error".into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn query_order_submissions_with_fulfillment() {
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

        let before = Utc::now();

        store
            .create_order_submission(&OrderSubmission::new(order.id()))
            .await
            .unwrap();
        store
            .update_order_submission(
                order.id(),
                &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
            )
            .await
            .unwrap();

        let submissions = store.order_submissions(before, Utc::now()).await.unwrap();

        assert!(submissions.iter().any(|(other, submission)| {
            other.id() == order.id()
                && submission.result() == Some(&Ok(OrderFulfillment::new(Decimal::new(15050, 2))))
        }));
    }

    #[tokio::test]
    async fn query_order_submissions_with_failure() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = store.create_order(&order_value(contract_id)).await.unwrap();

        let before = Utc::now();

        store
            .create_order_submission(&OrderSubmission::new(order.id()))
            .await
            .unwrap();
        store
            .update_order_submission(order.id(), &Err("insufficient funds".into()))
            .await
            .unwrap();

        let submissions = store.order_submissions(before, Utc::now()).await.unwrap();

        assert!(submissions.iter().any(|(other, submission)| {
            other.id() == order.id()
                && submission.result() == Some(&Err("insufficient funds".into()))
        }));
    }
}
