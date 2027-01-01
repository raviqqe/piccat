//! A Turso trade store.

use super::TradeStore;
use crate::AccountId;
use alloc::sync::Arc;
use async_trait::async_trait;
use jiff::Timestamp;
use piccat_core::{
    ContractId, Execution, ExecutionCommission, Money, Order, OrderEvent, OrderEventKind,
    OrderEventValue, OrderFulfillment, OrderSide, OrderType, OrderValue, TimeInForce, Timer,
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
    Database, Row, Rows, Value,
    transaction::{Transaction, TransactionBehavior},
};
use uuid::Uuid;

const ORDER_EVENT_INDEX: usize = 7;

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
    async fn update_order_outcome(
        &self,
        order_id: Uuid,
        outcome: &Result<OrderFulfillment, String>,
    ) -> Result<bool, StoreError> {
        let connection = connect(&self.database)?;
        let now = format_timestamp(self.timer.now().await);

        match outcome {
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

    async fn order_outcomes(
        &self,
        from: Timestamp,
        to: Timestamp,
        account: AccountId,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
        debug!(%from, %to, %account, "fetching order outcomes");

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

        let mut outcomes = vec![];

        while let Some(row) = rows.next().await? {
            if let Some(outcome) = order_outcome_from_row(&row)? {
                outcomes.push((order_from_row(&row)?, outcome));
            }
        }

        Ok(outcomes)
    }

    async fn order_outcome(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError> {
        debug!(%order_id, %account, "fetching order outcome by ID");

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
            Some(row) => Ok(Some((order_from_row(&row)?, order_outcome_from_row(&row)?))),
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

        let order = Order::new(
            Uuid::now_v7(),
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            order_value.time_in_force(),
            self.timer.now().await,
        );

        let mut connection = connect(&self.database)?;
        let transaction = Transaction::new(&mut connection, TransactionBehavior::Deferred).await?;

        transaction
            .execute(
                "insert into orders \
                     (id, contract_id, buy, quantity, time_in_force, account, created_at) \
                 values (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                (
                    order.id().to_string(),
                    i64::from(order.contract_id().value()),
                    order.side() == OrderSide::Buy,
                    order.quantity().to_string(),
                    order.time_in_force().to_string(),
                    i64::from(account.value()),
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

        order_event_from_row(
            &connect(&self.database)?
                .prepare(
                    "insert into order_events \
                         (order_id, kind, execution_id, execution_revision, price, \
                          quantity, executed_at, commission_amount, commission_currency, \
                          reason, created_at) \
                     select ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11 \
                     where exists (select 1 from orders where id = ?1) \
                     returning \
                         sequence as event_sequence, \
                         order_id as event_order_id, \
                         kind as event_kind, \
                         execution_id as event_execution_id, \
                         execution_revision as event_execution_revision, \
                         price as event_price, \
                         quantity as event_quantity, \
                         executed_at as event_executed_at, \
                         commission_amount as event_commission_amount, \
                         commission_currency as event_commission_currency, \
                         reason as event_reason, \
                         created_at as event_created_at",
                )
                .await?
                .query_row((
                    order_id.to_string(),
                    event.kind().to_string(),
                    execution
                        .map(Execution::id)
                        .or(commission.map(ExecutionCommission::execution_id)),
                    execution
                        .map(Execution::revision)
                        .or(commission.map(ExecutionCommission::revision))
                        .map(i64::from),
                    execution.map(|execution| execution.price().to_string()),
                    execution.map(|execution| execution.quantity().to_string()),
                    execution.map(|execution| format_timestamp(execution.executed_at())),
                    commission
                        .map(ExecutionCommission::commission)
                        .map(|money| money.amount().to_string()),
                    commission
                        .map(ExecutionCommission::commission)
                        .map(|money| money.currency().to_string()),
                    reason,
                    format_timestamp(self.timer.now().await),
                ))
                .await?,
            0,
        )
    }

    async fn order_ledger(
        &self,
        order_id: Uuid,
        account: AccountId,
    ) -> Result<Option<(Order, Vec<OrderEvent>)>, StoreError> {
        debug!(%order_id, %account, "fetching order ledger");

        Ok(order_ledgers_from_rows(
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
                         order_events.sequence as event_sequence, \
                         order_events.order_id as event_order_id, \
                         order_events.kind as event_kind, \
                         order_events.execution_id as event_execution_id, \
                         order_events.execution_revision as event_execution_revision, \
                         order_events.price as event_price, \
                         order_events.quantity as event_quantity, \
                         order_events.executed_at as event_executed_at, \
                         order_events.commission_amount as event_commission_amount, \
                         order_events.commission_currency \
                             as event_commission_currency, \
                         order_events.reason as event_reason, \
                         order_events.created_at as event_created_at \
                     from orders \
                     left join limit_orders on limit_orders.order_id = orders.id \
                     left join order_events on order_events.order_id = orders.id \
                     where orders.id = ?1 and orders.account = ?2 \
                     order by order_events.sequence",
                    (order_id.to_string(), i64::from(account.value())),
                )
                .await?,
        )
        .await?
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

        order_ledgers_from_rows(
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
                         order_events.sequence as event_sequence, \
                         order_events.order_id as event_order_id, \
                         order_events.kind as event_kind, \
                         order_events.execution_id as event_execution_id, \
                         order_events.execution_revision as event_execution_revision, \
                         order_events.price as event_price, \
                         order_events.quantity as event_quantity, \
                         order_events.executed_at as event_executed_at, \
                         order_events.commission_amount as event_commission_amount, \
                         order_events.commission_currency \
                             as event_commission_currency, \
                         order_events.reason as event_reason, \
                         order_events.created_at as event_created_at \
                     from orders \
                     left join limit_orders on limit_orders.order_id = orders.id \
                     join order_events on order_events.order_id = orders.id \
                     where orders.account = ?3 and orders.id in ( \
                         select order_id from order_events \
                         where created_at between ?1 and ?2 \
                     ) \
                     order by orders.created_at, orders.id, order_events.sequence",
                    (
                        format_timestamp(from),
                        format_timestamp(to),
                        i64::from(account.value()),
                    ),
                )
                .await?,
        )
        .await
    }

    async fn order_events_after(
        &self,
        sequence: u64,
        account: AccountId,
        limit: usize,
    ) -> Result<Vec<OrderEvent>, StoreError> {
        debug!(sequence, %account, limit, "fetching order events");

        let mut rows = connect(&self.database)?
            .query(
                "select \
                     order_events.sequence as event_sequence, \
                     order_events.order_id as event_order_id, \
                     order_events.kind as event_kind, \
                     order_events.execution_id as event_execution_id, \
                     order_events.execution_revision as event_execution_revision, \
                     order_events.price as event_price, \
                     order_events.quantity as event_quantity, \
                     order_events.executed_at as event_executed_at, \
                     order_events.commission_amount as event_commission_amount, \
                     order_events.commission_currency as event_commission_currency, \
                     order_events.reason as event_reason, \
                     order_events.created_at as event_created_at \
                 from order_events \
                 join orders on orders.id = order_events.order_id \
                 where order_events.sequence > ?1 and orders.account = ?2 \
                 order by order_events.sequence \
                 limit ?3",
                (
                    i64::try_from(sequence).unwrap_or(i64::MAX),
                    i64::from(account.value()),
                    i64::try_from(limit).unwrap_or(i64::MAX),
                ),
            )
            .await?;

        let mut events = vec![];

        while let Some(row) = rows.next().await? {
            events.push(order_event_from_row(&row, 0)?);
        }

        Ok(events)
    }

    async fn latest_order_event_sequence(&self) -> Result<Option<u64>, StoreError> {
        debug!("fetching latest order event sequence");

        connect(&self.database)?
            .query(
                "select sequence from order_events order by sequence desc limit 1",
                (),
            )
            .await?
            .next()
            .await?
            .map(|row| Ok(integer_column(&row, 0)?.try_into()?))
            .transpose()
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

async fn order_ledgers_from_rows(
    mut rows: Rows,
) -> Result<Vec<(Order, Vec<OrderEvent>)>, StoreError> {
    let mut ledgers = Vec::<(Order, Vec<_>)>::new();

    while let Some(row) = rows.next().await? {
        let order = order_from_row(&row)?;
        let event = (row.get_value(ORDER_EVENT_INDEX)? != Value::Null)
            .then(|| order_event_from_row(&row, ORDER_EVENT_INDEX))
            .transpose()?;

        match ledgers.last_mut() {
            Some((last, events)) if last.id() == order.id() => events.extend(event),
            _ => ledgers.push((order, event.into_iter().collect())),
        }
    }

    Ok(ledgers)
}

fn order_event_from_row(row: &Row, index: usize) -> Result<OrderEvent, StoreError> {
    Ok(OrderEvent::new(
        integer_column(row, index)?.try_into()?,
        text_column(row, index + 1)?
            .parse()
            .map_err(|error| StoreError::new(format!("invalid order id: {error}")))?,
        match text_column(row, index + 2)?.parse()? {
            OrderEventKind::Acceptance => OrderEventValue::Acceptance,
            OrderEventKind::Execution => OrderEventValue::Execution(Execution::new(
                text_column(row, index + 3)?,
                integer_column(row, index + 4)?.try_into()?,
                text_column(row, index + 5)?.parse()?,
                text_column(row, index + 6)?.parse()?,
                parse_timestamp(&text_column(row, index + 7)?)?,
            )),
            OrderEventKind::Commission => OrderEventValue::Commission(ExecutionCommission::new(
                text_column(row, index + 3)?,
                integer_column(row, index + 4)?.try_into()?,
                Money::new(
                    text_column(row, index + 8)?.parse()?,
                    text_column(row, index + 9)?.parse()?,
                ),
            )),
            OrderEventKind::Cancellation => OrderEventValue::Cancellation {
                reason: text_column(row, index + 10)?,
            },
            OrderEventKind::Rejection => OrderEventValue::Rejection {
                reason: text_column(row, index + 10)?,
            },
        },
        parse_timestamp(&text_column(row, index + 11)?)?,
    ))
}

fn order_outcome_from_row(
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

    trade_store_tests!(
        {
            let database = create_test_database().await;
            (
                TursoContractStore::new(database.clone()),
                TursoTradeStore::new(database, Arc::new(ClockTimer::new())),
            )
        },
        |timer| async move {
            let database = create_test_database().await;
            (
                TursoContractStore::new(database.clone()),
                TursoTradeStore::new(database, timer),
            )
        }
    );

    #[tokio::test]
    async fn skip_sequence_of_deleted_order_event() {
        let database = create_test_database().await;
        let store = TursoTradeStore::new(database.clone(), Arc::new(ClockTimer::new()));
        let order = create_order(
            &store,
            create_contract(&TursoContractStore::new(database.clone())).await,
            LIVE_ACCOUNT,
        )
        .await;

        store
            .create_order_event(order.id(), &OrderEventValue::Acceptance)
            .await
            .unwrap();
        connect(&database)
            .unwrap()
            .execute("delete from order_events", ())
            .await
            .unwrap();

        assert_eq!(
            store
                .create_order_event(order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap()
                .sequence(),
            2,
        );
    }
}
