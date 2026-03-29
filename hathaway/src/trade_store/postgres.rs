//! A PostgreSQL trade store.

use super::StoreError;
use crate::{
    ContractId, Order, OrderFulfillment, OrderSide, OrderSubmission, OrderType, TradeDecision,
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
                "insert into orders (id, contract_id, buy, quantity, created_at) \
                 values ($1, $2, $3, $4, $5)",
            )
            .bind(order.id())
            .bind(order.contract_id().value() as i32)
            .bind(order.side() == OrderSide::Buy)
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
    use crate::{
        Contract, ContractStore, OrderFulfillment, PostgresContractStore, TradeAction,
        TradeDecision,
    };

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
            .create(&Contract::new(symbol, "USD".into(), "SMART".into()))
            .await
            .unwrap()
            .id()
    }

    #[tokio::test]
    async fn create_decision_with_actions() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let decision = TradeDecision::new(
            vec![
                TradeAction::new(
                    Order::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                    ),
                    "bullish momentum".into(),
                    Decimal::new(80, 2),
                ),
                TradeAction::new(
                    Order::new(
                        contract_id,
                        OrderSide::Sell,
                        OrderType::Limit {
                            price: Decimal::new(200, 0),
                        },
                        Decimal::new(5, 0),
                    ),
                    "take profit".into(),
                    Decimal::new(70, 2),
                ),
            ],
            "cautiously optimistic".into(),
            "moderate risk".into(),
        );

        store.create_decision(&decision).await.unwrap();
    }

    #[tokio::test]
    async fn create_hold_decision() {
        let store = PostgresTradeStore::new(create_pool().await);

        store
            .create_decision(&TradeDecision::new(
                vec![],
                "range-bound".into(),
                "low risk".into(),
            ))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn query_orders_by_time_range() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let before = Utc::now();
        let order = Order::new(
            contract_id,
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
        );
        let order_id = order.id();

        store
            .create_decision(&TradeDecision::new(
                vec![TradeAction::new(order, "test".into(), Decimal::new(90, 2))],
                "outlook".into(),
                "assessment".into(),
            ))
            .await
            .unwrap();

        let orders = store.orders(before, Utc::now()).await.unwrap();

        assert!(orders.iter().any(|order| order.id() == order_id));
    }

    #[tokio::test]
    async fn query_orders_outside_time_range() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = Order::new(
            contract_id,
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
        );
        let order_id = order.id();

        store
            .create_decision(&TradeDecision::new(
                vec![TradeAction::new(order, "test".into(), Decimal::new(90, 2))],
                "outlook".into(),
                "assessment".into(),
            ))
            .await
            .unwrap();

        let far_past = DateTime::from_timestamp(0, 0).unwrap();
        let orders = store
            .orders(far_past, far_past + chrono::Duration::seconds(1))
            .await
            .unwrap();

        assert!(!orders.iter().any(|order| order.id() == order_id));
    }

    #[tokio::test]
    async fn create_and_fulfill_order_submission() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = Order::new(
            contract_id,
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
        );
        let order_id = order.id();

        store
            .create_decision(&TradeDecision::new(
                vec![TradeAction::new(order, "test".into(), Decimal::new(90, 2))],
                "outlook".into(),
                "assessment".into(),
            ))
            .await
            .unwrap();

        let submission = OrderSubmission::new(order_id);
        store.create_order_submission(&submission).await.unwrap();

        let fulfillment = OrderFulfillment::new(Decimal::new(15050, 2));
        store
            .update_order_submission(order_id, &Ok(fulfillment))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn create_and_fail_order_submission() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = Order::new(
            contract_id,
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
        );
        let order_id = order.id();

        store
            .create_decision(&TradeDecision::new(
                vec![TradeAction::new(order, "test".into(), Decimal::new(90, 2))],
                "outlook".into(),
                "assessment".into(),
            ))
            .await
            .unwrap();

        let submission = OrderSubmission::new(order_id);
        store.create_order_submission(&submission).await.unwrap();

        store
            .update_order_submission(order_id, &Err("broker error".into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn query_order_submissions_with_fulfillment() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = Order::new(
            contract_id,
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(150, 0),
            },
            Decimal::new(10, 0),
        );
        let order_id = order.id();

        store
            .create_decision(&TradeDecision::new(
                vec![TradeAction::new(order, "test".into(), Decimal::new(90, 2))],
                "outlook".into(),
                "assessment".into(),
            ))
            .await
            .unwrap();

        let before = Utc::now();

        let submission = OrderSubmission::new(order_id);
        store.create_order_submission(&submission).await.unwrap();

        store
            .update_order_submission(order_id, &Ok(OrderFulfillment::new(Decimal::new(15050, 2))))
            .await
            .unwrap();

        let submissions = store.order_submissions(before, Utc::now()).await.unwrap();

        assert!(submissions.iter().any(|(order, submission)| {
            order.id() == order_id
                && submission.result() == Some(&Ok(OrderFulfillment::new(Decimal::new(15050, 2))))
        }));
    }

    #[tokio::test]
    async fn query_order_submissions_with_failure() {
        let pool = create_pool().await;
        let contract_id = create_contract(&pool).await;
        let store = PostgresTradeStore::new(pool);

        let order = Order::new(
            contract_id,
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
        );
        let order_id = order.id();

        store
            .create_decision(&TradeDecision::new(
                vec![TradeAction::new(order, "test".into(), Decimal::new(90, 2))],
                "outlook".into(),
                "assessment".into(),
            ))
            .await
            .unwrap();

        let before = Utc::now();

        let submission = OrderSubmission::new(order_id);
        store.create_order_submission(&submission).await.unwrap();

        store
            .update_order_submission(order_id, &Err("insufficient funds".into()))
            .await
            .unwrap();

        let submissions = store.order_submissions(before, Utc::now()).await.unwrap();

        assert!(submissions.iter().any(|(order, submission)| {
            order.id() == order_id && submission.result() == Some(&Err("insufficient funds".into()))
        }));
    }
}
