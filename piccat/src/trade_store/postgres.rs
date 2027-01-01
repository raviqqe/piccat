//! A PostgreSQL trade store.

use super::StoreError;
use crate::{AccountId, trade_store::TradeStore};
use alloc::sync::Arc;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use jiff::Timestamp;
use piccat_core::{
    ContractId, Execution, ExecutionCommission, Money, Order, OrderEvent, OrderEventKind,
    OrderEventValue, OrderFulfillment, OrderSide, OrderType, OrderValue, TimeInForce, Timer,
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

    async fn create_order(
        &self,
        order_value: &OrderValue,
        rationale: &str,
        account: AccountId,
    ) -> Result<Order, StoreError> {
        debug!(contract_id = %order_value.contract_id(), %account, "creating order");

        let created_at = self.timer.now().await;
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;

        let order_row = transaction
            .query_one(
                &transaction
                    .prepare_cached(
                        "insert into orders \
                             (contract_id, buy, quantity, time_in_force, account, created_at) \
                         values ($1, $2, $3, $4::text::time_in_force, $5, $6) \
                         returning id",
                    )
                    .await?,
                &[
                    &(order_value.contract_id().value() as i32),
                    &(order_value.side() == OrderSide::Buy),
                    &order_value.quantity(),
                    &order_value.time_in_force().to_string(),
                    &i16::try_from(account.value())?,
                    &created_at,
                ],
            )
            .await?;

        let order = Order::new(
            order_row.try_get("id")?,
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            order_value.time_in_force(),
            created_at,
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

        Ok(order)
    }

    async fn create_order_event(
        &self,
        order_id: Uuid,
        event: &OrderEventValue,
    ) -> Result<OrderEvent, StoreError> {
        debug!(%order_id, kind = %event.kind(), "creating order event");

        let (execution, commission, reason) = match event {
            OrderEventValue::Acceptance => (None, None, None),
            OrderEventValue::Execution(execution) => (Some(execution), None, None),
            OrderEventValue::Commission(commission) => (None, Some(commission), None),
            OrderEventValue::Cancellation { reason } | OrderEventValue::Rejection { reason } => {
                (None, None, Some(reason.as_str()))
            }
        };
        let client = self.pool.get().await?;

        order_event_from_row(
            &client
                .query_one(
                    &client
                        .prepare_cached(
                            "insert into order_events \
                                 (order_id, kind, execution_id, execution_revision, price, \
                                  quantity, executed_at, commission_amount, commission_currency, \
                                  reason, created_at) \
                             values \
                                 ($1, $2::text::order_event_kind, $3, $4, $5, $6, $7, $8, \
                                  $9::text::currency, $10, $11) \
                             returning \
                                 sequence as event_sequence, \
                                 order_id as event_order_id, \
                                 kind::text as event_kind, \
                                 execution_id as event_execution_id, \
                                 execution_revision as event_execution_revision, \
                                 price as event_price, \
                                 quantity as event_quantity, \
                                 executed_at as event_executed_at, \
                                 commission_amount as event_commission_amount, \
                                 commission_currency::text as event_commission_currency, \
                                 reason as event_reason, \
                                 created_at as event_created_at",
                        )
                        .await?,
                    &[
                        &order_id,
                        &event.kind().to_string(),
                        &execution
                            .map(Execution::id)
                            .or(commission.map(ExecutionCommission::execution_id)),
                        &execution
                            .map(Execution::revision)
                            .or(commission.map(ExecutionCommission::revision))
                            .map(i64::from),
                        &execution.map(Execution::price),
                        &execution.map(Execution::quantity),
                        &execution.map(Execution::executed_at),
                        &commission
                            .map(ExecutionCommission::commission)
                            .map(|money| money.amount()),
                        &commission
                            .map(ExecutionCommission::commission)
                            .map(|money| money.currency().to_string()),
                        &reason,
                        &self.timer.now().await,
                    ],
                )
                .await?,
        )
    }

    async fn order_ledger(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Vec<OrderEvent>)>, StoreError> {
        debug!(%order_id, %account, "fetching order ledger");

        let client = self.pool.get().await?;

        Ok(order_ledgers_from_rows(
            &client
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
                                 order_events.sequence as event_sequence, \
                                 order_events.order_id as event_order_id, \
                                 order_events.kind::text as event_kind, \
                                 order_events.execution_id as event_execution_id, \
                                 order_events.execution_revision as event_execution_revision, \
                                 order_events.price as event_price, \
                                 order_events.quantity as event_quantity, \
                                 order_events.executed_at as event_executed_at, \
                                 order_events.commission_amount as event_commission_amount, \
                                 order_events.commission_currency::text \
                                     as event_commission_currency, \
                                 order_events.reason as event_reason, \
                                 order_events.created_at as event_created_at \
                             from orders \
                             left join limit_orders on limit_orders.order_id = orders.id \
                             left join order_events on order_events.order_id = orders.id \
                             where orders.id = $1 and orders.account = $2 \
                             order by order_events.sequence",
                        )
                        .await?,
                    &[&order_id, &i16::try_from(account.value())?],
                )
                .await?,
        )?
        .into_iter()
        .next())
    }

    async fn order_ledgers(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Vec<OrderEvent>)>, StoreError> {
        debug!(%from, %to, %account, "fetching order ledgers");

        let client = self.pool.get().await?;

        order_ledgers_from_rows(
            &client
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
                                 order_events.sequence as event_sequence, \
                                 order_events.order_id as event_order_id, \
                                 order_events.kind::text as event_kind, \
                                 order_events.execution_id as event_execution_id, \
                                 order_events.execution_revision as event_execution_revision, \
                                 order_events.price as event_price, \
                                 order_events.quantity as event_quantity, \
                                 order_events.executed_at as event_executed_at, \
                                 order_events.commission_amount as event_commission_amount, \
                                 order_events.commission_currency::text \
                                     as event_commission_currency, \
                                 order_events.reason as event_reason, \
                                 order_events.created_at as event_created_at \
                             from orders \
                             left join limit_orders on limit_orders.order_id = orders.id \
                             join order_events on order_events.order_id = orders.id \
                             where orders.account = $3 and orders.id in ( \
                                 select order_id from order_events \
                                 where created_at between $1 and $2 \
                             ) \
                             order by orders.created_at, orders.id, order_events.sequence",
                        )
                        .await?,
                    &[&from, &to, &i16::try_from(account.value())?],
                )
                .await?,
        )
    }

    async fn order_events_after(
        &self,
        sequence: u64,
        account: AccountId,
        limit: usize,
    ) -> Result<Vec<OrderEvent>, StoreError> {
        debug!(sequence, %account, limit, "fetching order events");

        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select \
                             order_events.sequence as event_sequence, \
                             order_events.order_id as event_order_id, \
                             order_events.kind::text as event_kind, \
                             order_events.execution_id as event_execution_id, \
                             order_events.execution_revision as event_execution_revision, \
                             order_events.price as event_price, \
                             order_events.quantity as event_quantity, \
                             order_events.executed_at as event_executed_at, \
                             order_events.commission_amount as event_commission_amount, \
                             order_events.commission_currency::text as event_commission_currency, \
                             order_events.reason as event_reason, \
                             order_events.created_at as event_created_at \
                         from order_events \
                         join orders on orders.id = order_events.order_id \
                         where order_events.sequence > $1 and orders.account = $2 \
                         order by order_events.sequence \
                         limit $3",
                    )
                    .await?,
                &[
                    &i64::try_from(sequence).unwrap_or(i64::MAX),
                    &i16::try_from(account.value())?,
                    &i64::try_from(limit).unwrap_or(i64::MAX),
                ],
            )
            .await?
            .iter()
            .map(order_event_from_row)
            .collect()
    }

    async fn latest_order_event_sequence(&self) -> Result<Option<u64>, StoreError> {
        debug!("fetching latest order event sequence");

        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select sequence from order_events order by sequence desc limit 1",
                    )
                    .await?,
                &[],
            )
            .await?
            .map(|row| Ok(row.try_get::<_, i64>("sequence")?.try_into()?))
            .transpose()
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

fn order_ledgers_from_rows(rows: &[Row]) -> Result<Vec<(Order, Vec<OrderEvent>)>, StoreError> {
    rows.iter()
        .try_fold(vec![], |mut ledgers: Vec<(Order, Vec<_>)>, row| {
            let order = decode_order(row)?;
            let event = row
                .try_get::<_, Option<i64>>("event_sequence")?
                .map(|_| order_event_from_row(row))
                .transpose()?;

            match ledgers.last_mut() {
                Some((last, events)) if last.id() == order.id() => events.extend(event),
                _ => ledgers.push((order, event.into_iter().collect())),
            }

            Ok(ledgers)
        })
}

fn order_event_from_row(row: &Row) -> Result<OrderEvent, StoreError> {
    Ok(OrderEvent::new(
        row.try_get::<_, i64>("event_sequence")?.try_into()?,
        row.try_get("event_order_id")?,
        match row.try_get::<_, String>("event_kind")?.parse()? {
            OrderEventKind::Acceptance => OrderEventValue::Acceptance,
            OrderEventKind::Execution => OrderEventValue::Execution(Execution::new(
                row.try_get("event_execution_id")?,
                row.try_get::<_, i64>("event_execution_revision")?
                    .try_into()?,
                row.try_get("event_price")?,
                row.try_get("event_quantity")?,
                row.try_get("event_executed_at")?,
            )),
            OrderEventKind::Commission => OrderEventValue::Commission(ExecutionCommission::new(
                row.try_get("event_execution_id")?,
                row.try_get::<_, i64>("event_execution_revision")?
                    .try_into()?,
                Money::new(
                    row.try_get("event_commission_amount")?,
                    row.try_get::<_, String>("event_commission_currency")?
                        .parse()?,
                ),
            )),
            OrderEventKind::Cancellation => OrderEventValue::Cancellation {
                reason: row.try_get("event_reason")?,
            },
            OrderEventKind::Rejection => OrderEventValue::Rejection {
                reason: row.try_get("event_reason")?,
            },
        },
        row.try_get("event_created_at")?,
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

    trade_store_tests!(
        {
            let pool = create_pool_with_accounts().await;
            (
                PostgresContractStore::new(pool.clone()),
                PostgresTradeStore::new(pool, Arc::new(ClockTimer::new())),
            )
        },
        |timer| async move {
            let pool = create_pool_with_accounts().await;
            (
                PostgresContractStore::new(pool.clone()),
                PostgresTradeStore::new(pool, timer),
            )
        }
    );

    #[tokio::test]
    async fn reject_order_for_unknown_account() {
        let pool = create_pool().await;

        assert!(
            PostgresTradeStore::new(pool.clone(), Arc::new(ClockTimer::new()))
                .create_order(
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
                    LIVE_ACCOUNT,
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn reject_order_event_for_unknown_order() {
        assert!(
            PostgresTradeStore::new(create_pool().await, Arc::new(ClockTimer::new()))
                .create_order_event(Uuid::now_v7(), &OrderEventValue::Acceptance)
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
