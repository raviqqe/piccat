use crate::{
    AccountId,
    external_broker_client::{
        ExternalBrokerClientError, OrderEventEntry, OrderEventStream,
        interactive_brokers::{
            CANCELLED_ORDER_STATUSES, cache_key::cache_key, date_time::convert_time,
            notice::process_notice,
        },
    },
};
use alloc::{collections::BTreeMap, sync::Arc};
use core::{
    fmt::Display,
    future::{Future, ready},
    time::Duration,
};
use futures::{Stream, StreamExt, TryStreamExt, stream};
use ibapi::{
    Client, WireTime,
    notices::{Notice, NoticeEvent},
    orders::{
        ApiOnly, CommissionAndFeesReport, CompletedOrder, Execution as IbExecution,
        ExecutionFilter, Executions, Order as IbOrder, OrderState, OrderStatusKind, OrderUpdate,
        Orders,
    },
    subscriptions::{Gap, Subscription, SubscriptionItem},
};
use jiff::{Timestamp, tz::TimeZone};
use piccat_core::{Cache, Execution, ExecutionCommission, Money, OrderEventValue};
use rust_decimal::Decimal;
use tracing::{error, info, warn};
use uuid::Uuid;

const KEY_NAMESPACE: &[&str] = &["order_update"];
const ACCOUNT_KEY_KIND: &str = "account";
const EXECUTION_KEY_KIND: &str = "execution";
const EXECUTION_ACCOUNT_KEY_KIND: &str = "execution_account";
const EXECUTION_ORDER_REFERENCE_KEY_KIND: &str = "execution_order_reference";
const ORDER_REFERENCE_KEY_KIND: &str = "order_reference";
const REJECT_REASON_KEY_KIND: &str = "reject_reason";
const CONNECTIVITY_RESTORED_CODES: &[i32] = &[1101, 1102];
// Gateways return no executions for more days.
const EXECUTION_DAYS: i32 = 7;
const REJECTED_COMPLETED_STATUS_PREFIX: &str = "Rejected";
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg_attr(test, derive(Default))]
struct OrderSnapshot {
    open_orders: Vec<Orders>,
    completed_orders: Vec<CompletedOrder>,
    executions: Vec<Executions>,
}

enum OrderInput {
    Notice(NoticeEvent),
    Replay,
    Update(Box<Result<SubscriptionItem<OrderUpdate>, ibapi::Error>>),
}

struct OrderUpdateHandler {
    cache: Arc<dyn Cache + Send + Sync>,
    namespace: String,
    ttl: Duration,
    accounts: Arc<BTreeMap<String, AccountId>>,
    client_id: i32,
}

impl OrderUpdateHandler {
    const fn new(
        cache: Arc<dyn Cache + Send + Sync>,
        namespace: String,
        ttl: Duration,
        accounts: Arc<BTreeMap<String, AccountId>>,
        client_id: i32,
    ) -> Self {
        Self {
            cache,
            namespace,
            ttl,
            accounts,
            client_id,
        }
    }

    async fn process<
        F: Future<Output = Result<Option<OrderSnapshot>, ExternalBrokerClientError>>,
    >(
        &self,
        input: OrderInput,
        fetch_snapshot: impl Fn() -> F,
    ) -> Result<Vec<OrderEventEntry>, ExternalBrokerClientError> {
        Ok(match input {
            OrderInput::Notice(event) if is_replay_trigger(&event) => {
                info!(%event, "order replay triggered");

                self.replay(fetch_snapshot).await?
            }
            OrderInput::Notice(_) => vec![],
            OrderInput::Replay => self.replay(fetch_snapshot).await?,
            OrderInput::Update(item) => match (*item)? {
                SubscriptionItem::Data(update) => self.handle(update).await?.into_iter().collect(),
                SubscriptionItem::Notice(notice) => {
                    self.handle_notice(&notice).await?.into_iter().collect()
                }
                SubscriptionItem::Gap(gap) => {
                    warn!(%gap, "order update gap");

                    self.replay(fetch_snapshot).await?
                }
            },
        })
    }

    async fn replay<
        F: Future<Output = Result<Option<OrderSnapshot>, ExternalBrokerClientError>>,
    >(
        &self,
        fetch_snapshot: impl Fn() -> F,
    ) -> Result<Vec<OrderEventEntry>, ExternalBrokerClientError> {
        info!("replaying order events");

        let entries = if let Some(snapshot) = fetch_snapshot().await? {
            self.handle_snapshot(snapshot).await?
        } else {
            vec![]
        };

        info!(count = entries.len(), "order events replayed");

        Ok(entries)
    }

    async fn handle_snapshot(
        &self,
        snapshot: OrderSnapshot,
    ) -> Result<Vec<OrderEventEntry>, ExternalBrokerClientError> {
        let executions = snapshot
            .executions
            .iter()
            .filter_map(|row| {
                if let Executions::ExecutionData(data) = row
                    && data.execution.client_id == self.client_id
                {
                    Some(&data.execution)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        // Commission reports carry no client IDs, so only their executions tell their clients.
        let executions_by_id = executions
            .iter()
            .map(|execution| (execution.execution_id.as_str(), *execution))
            .collect::<BTreeMap<_, _>>();

        // Old orders might reuse IB order IDs of current ones, so only open orders cache order
        // state.
        stream::iter(
            snapshot
                .open_orders
                .into_iter()
                .filter_map(|row| match row {
                    Orders::OpenOrder(data) if data.order.client_id == self.client_id => {
                        Some(OrderUpdate::OpenOrder(data))
                    }
                    Orders::OrderStatus(status) if status.client_id == self.client_id => {
                        Some(OrderUpdate::OrderStatus(status))
                    }
                    Orders::OpenOrder(_) | Orders::OrderStatus(_) => None,
                }),
        )
        .then(|update| self.handle(update))
        .map_ok(|entry| {
            entry.map(|entry| OrderEventEntry {
                replayed: true,
                ..entry
            })
        })
        // Executions come before cancellations as in live updates, so that cancelled quantities
        // exclude executed ones.
        .chain(stream::iter(&executions).then(|execution| async move {
            self.replay_execution(execution)
                .await
                .map(Some)
                .map_err(|error| row_error("execution", &execution.execution_id, error))
        }))
        .chain(stream::iter(
            snapshot
                .executions
                .iter()
                .filter_map(|row| {
                    if let Executions::CommissionAndFeesReport(report) = row {
                        executions_by_id
                            .get(report.execution_id.as_str())
                            .map(|execution| {
                                self.replay_commission(report, execution).map(Some).map_err(
                                    |error| {
                                        row_error(
                                            "commission report for execution",
                                            &report.execution_id,
                                            error,
                                        )
                                    },
                                )
                            })
                    } else {
                        None
                    }
                })
                .chain(
                    snapshot
                        .completed_orders
                        .iter()
                        // Completed orders without order IDs are unidentifiable.
                        .filter(|order| {
                            order.order.client_id == self.client_id && order.order.order_id != 0
                        })
                        .map(|order| {
                            self.replay_completed_order(order)
                                .map_err(|error| row_error("order", order.order.order_id, error))
                        }),
                ),
        ))
        .try_filter_map(|entry| ready(Ok(entry)))
        .try_collect()
        .await
    }

    async fn handle(
        &self,
        update: OrderUpdate,
    ) -> Result<Option<OrderEventEntry>, ExternalBrokerClientError> {
        self.handle_update(&update)
            .await
            .map_err(|error| match &update {
                OrderUpdate::CommissionAndFeesReport(report) => row_error(
                    "commission report for execution",
                    &report.execution_id,
                    error,
                ),
                OrderUpdate::ExecutionData(data) => {
                    row_error("execution", &data.execution.execution_id, error)
                }
                OrderUpdate::OpenOrder(data) => row_error("order", data.order.order_id, error),
                OrderUpdate::OrderBound(bound) => row_error("order", bound.order_id, error),
                OrderUpdate::OrderStatus(status) => row_error("order", status.order_id, error),
            })
    }

    async fn handle_update(
        &self,
        update: &OrderUpdate,
    ) -> Result<Option<OrderEventEntry>, ExternalBrokerClientError> {
        Ok(match update {
            OrderUpdate::OrderStatus(status) => {
                info!(
                    filled = status.filled,
                    order_id = status.order_id,
                    perm_id = status.perm_id,
                    status = status.status.as_str(),
                    "order update status",
                );

                if CANCELLED_ORDER_STATUSES.contains(&status.status) {
                    // Replays recover cancellations of orders whose open-order frames were lost.
                    self.find_entry(
                        status.order_id,
                        OrderEventValue::Cancellation {
                            reason: cancellation_reason(
                                &status.status,
                                &self.reject_reason(status.order_id).await?,
                            ),
                        },
                    )
                    .await?
                    .or_else(|| {
                        warn!(
                            order_id = status.order_id,
                            "order cancellation for unknown order",
                        );

                        None
                    })
                } else {
                    None
                }
            }
            OrderUpdate::ExecutionData(data) => {
                info!(
                    account = data.execution.account,
                    execution_id = data.execution.execution_id,
                    order_id = data.execution.order_id,
                    "execution data received"
                );

                let execution = convert_execution(&data.execution)?;

                self.set_order_account(data.execution.order_id, &data.execution.account)
                    .await?;
                self.set_order_reference(data.execution.order_id, &data.execution.order_ref)
                    .await?;

                let entry = self
                    .entry(
                        data.execution.order_id,
                        OrderEventValue::Execution(execution),
                    )
                    .await?;

                self.set_execution_state(&data.execution, entry.order_id)
                    .await?;

                Some(entry)
            }
            OrderUpdate::CommissionAndFeesReport(report) => {
                info!(
                    amount = report.commission_and_fees,
                    currency = report.currency,
                    execution_id = report.execution_id,
                    "commission report received"
                );

                if let Some(order_id) = self
                    .cache
                    .get(&execution_key(&self.namespace, &report.execution_id))
                    .await?
                    .map(|value| value.parse::<i32>())
                    .transpose()?
                {
                    Some(
                        self.execution_entry(
                            &report.execution_id,
                            order_id,
                            OrderEventValue::Commission(convert_commission(report)?),
                        )
                        .await?,
                    )
                } else {
                    // TODO Make this an error of `Result`.
                    error!(
                        execution_id = report.execution_id,
                        "commission report without execution data",
                    );

                    None
                }
            }
            OrderUpdate::OpenOrder(data) if data.order.what_if => {
                info!(order_id = data.order.order_id, "skipping what-if order");

                None
            }
            OrderUpdate::OpenOrder(data) => {
                info!(
                    account = data.order.account,
                    order_id = data.order.order_id,
                    perm_id = data.order.perm_id,
                    reject_reason = data.order_state.reject_reason,
                    status = data.order_state.status.as_str(),
                    warning_text = data.order_state.warning_text,
                    "open order"
                );

                self.set_order_state(&data.order, &data.order_state).await?;

                None
            }
            OrderUpdate::OrderBound(bound) => {
                info!(
                    client_id = bound.client_id,
                    order_id = bound.order_id,
                    perm_id = bound.perm_id,
                    "order bound",
                );

                None
            }
        })
    }

    fn replay_completed_order(
        &self,
        order: &CompletedOrder,
    ) -> Result<Option<OrderEventEntry>, ExternalBrokerClientError> {
        if order.order.what_if {
            info!(order_id = order.order.order_id, "skipping what-if order");

            return Ok(None);
        }

        info!(
            account = order.order.account,
            completed_status = order.order_state.completed_status,
            order_id = order.order.order_id,
            perm_id = order.order.perm_id,
            status = order.order_state.status.as_str(),
            "completed order",
        );

        Ok(
            if CANCELLED_ORDER_STATUSES.contains(&order.order_state.status) {
                Some(
                    self.replayed_entry(
                        order.order.order_id,
                        &order.order.account,
                        &order.order.order_ref,
                        // Gateways list orders rejected on submission as cancelled ones.
                        if order
                            .order_state
                            .completed_status
                            .starts_with(REJECTED_COMPLETED_STATUS_PREFIX)
                        {
                            OrderEventValue::Rejection {
                                reason: order.order_state.completed_status.clone(),
                            }
                        } else {
                            OrderEventValue::Cancellation {
                                reason: cancellation_reason(
                                    &order.order_state.status,
                                    &order.order_state.reject_reason,
                                ),
                            }
                        },
                    )?,
                )
            } else {
                None
            },
        )
    }

    async fn replay_execution(
        &self,
        execution: &IbExecution,
    ) -> Result<OrderEventEntry, ExternalBrokerClientError> {
        info!(
            account = execution.account,
            execution_id = execution.execution_id,
            order_id = execution.order_id,
            "execution data replayed",
        );

        let entry = self.replayed_entry(
            execution.order_id,
            &execution.account,
            &execution.order_ref,
            OrderEventValue::Execution(convert_execution(execution)?),
        )?;

        // Unlike order IDs, execution IDs are never reused.
        self.set_execution_state(execution, entry.order_id).await?;

        Ok(entry)
    }

    fn replay_commission(
        &self,
        report: &CommissionAndFeesReport,
        execution: &IbExecution,
    ) -> Result<OrderEventEntry, ExternalBrokerClientError> {
        info!(
            amount = report.commission_and_fees,
            currency = report.currency,
            execution_id = report.execution_id,
            "commission report replayed",
        );

        self.replayed_entry(
            execution.order_id,
            &execution.account,
            &execution.order_ref,
            OrderEventValue::Commission(convert_commission(report)?),
        )
    }

    fn replayed_entry(
        &self,
        order_id: i32,
        ib_account: &str,
        reference: &str,
        event: OrderEventValue,
    ) -> Result<OrderEventEntry, ExternalBrokerClientError> {
        Ok(OrderEventEntry {
            account: self.accounts.get(ib_account).copied().ok_or_else(|| {
                ExternalBrokerClientError::new(format!("unknown account: {ib_account}"))
            })?,
            external_id: order_id.to_string(),
            order_id: parse_optional_order_reference(reference)?,
            event,
            replayed: true,
        })
    }

    async fn handle_notice(
        &self,
        notice: &Notice,
    ) -> Result<Option<OrderEventEntry>, ExternalBrokerClientError> {
        let Err(error) = process_notice(notice, "order update") else {
            return Ok(None);
        };
        let Some(order_id) = notice.request_id else {
            return Err(error);
        };

        // Orders rejected on submission are never acknowledged by the broker, and their
        // submitters record the rejections instead.
        Ok(self
            .find_entry(
                order_id,
                OrderEventValue::Rejection {
                    reason: error.to_string(),
                },
            )
            .await?
            .or_else(|| {
                warn!(order_id, %error, "order update error for unknown order");

                None
            }))
    }

    async fn entry(
        &self,
        order_id: i32,
        event: OrderEventValue,
    ) -> Result<OrderEventEntry, ExternalBrokerClientError> {
        self.find_entry(order_id, event)
            .await?
            .ok_or_else(|| ExternalBrokerClientError::new("no known account"))
    }

    async fn find_entry(
        &self,
        order_id: i32,
        event: OrderEventValue,
    ) -> Result<Option<OrderEventEntry>, ExternalBrokerClientError> {
        Ok(
            if let Some(account) = self.find_order_account(order_id).await? {
                Some(OrderEventEntry {
                    account,
                    external_id: order_id.to_string(),
                    order_id: self.order_reference(order_id).await?,
                    event,
                    replayed: false,
                })
            } else {
                None
            },
        )
    }

    async fn execution_entry(
        &self,
        execution_id: &str,
        order_id: i32,
        event: OrderEventValue,
    ) -> Result<OrderEventEntry, ExternalBrokerClientError> {
        Ok(OrderEventEntry {
            account: self
                .cached_account(&execution_account_key(&self.namespace, execution_id))
                .await?
                .ok_or_else(|| ExternalBrokerClientError::new("no known account"))?,
            external_id: order_id.to_string(),
            order_id: self
                .cached_order_reference(&execution_order_reference_key(
                    &self.namespace,
                    execution_id,
                ))
                .await?,
            event,
            replayed: false,
        })
    }

    async fn find_order_account(
        &self,
        order_id: i32,
    ) -> Result<Option<AccountId>, ExternalBrokerClientError> {
        self.cached_account(&account_key(&self.namespace, order_id))
            .await
    }

    async fn cached_account(
        &self,
        key: &str,
    ) -> Result<Option<AccountId>, ExternalBrokerClientError> {
        Ok(self
            .cache
            .get(key)
            .await?
            .and_then(|ib_account| self.accounts.get(&ib_account).copied()))
    }

    async fn set_order_account(
        &self,
        order_id: i32,
        ib_account: &str,
    ) -> Result<(), ExternalBrokerClientError> {
        self.cache
            .set(
                &account_key(&self.namespace, order_id),
                ib_account,
                Some(self.ttl),
            )
            .await?;

        Ok(())
    }

    async fn order_reference(
        &self,
        order_id: i32,
    ) -> Result<Option<Uuid>, ExternalBrokerClientError> {
        self.cached_order_reference(&order_reference_key(&self.namespace, order_id))
            .await
    }

    async fn cached_order_reference(
        &self,
        key: &str,
    ) -> Result<Option<Uuid>, ExternalBrokerClientError> {
        self.cache
            .get(key)
            .await?
            .as_deref()
            .map(parse_order_reference)
            .transpose()
    }

    async fn set_order_reference(
        &self,
        order_id: i32,
        reference: &str,
    ) -> Result<(), ExternalBrokerClientError> {
        // An empty reference never overwrites one that another message reported.
        if let Some(reference) = parse_optional_order_reference(reference)? {
            self.cache
                .set(
                    &order_reference_key(&self.namespace, order_id),
                    &reference.to_string(),
                    Some(self.ttl),
                )
                .await?;
        }

        Ok(())
    }

    async fn set_order_state(
        &self,
        order: &IbOrder,
        state: &OrderState,
    ) -> Result<(), ExternalBrokerClientError> {
        self.set_order_account(order.order_id, &order.account)
            .await?;
        self.set_order_reference(order.order_id, &order.order_ref)
            .await?;
        self.cache
            .set(
                &reject_reason_key(&self.namespace, order.order_id),
                &state.reject_reason,
                Some(self.ttl),
            )
            .await?;

        Ok(())
    }

    async fn set_execution_state(
        &self,
        execution: &IbExecution,
        reference: Option<Uuid>,
    ) -> Result<(), ExternalBrokerClientError> {
        self.cache
            .set(
                &execution_key(&self.namespace, &execution.execution_id),
                &execution.order_id.to_string(),
                Some(self.ttl),
            )
            .await?;
        self.cache
            .set(
                &execution_account_key(&self.namespace, &execution.execution_id),
                &execution.account,
                Some(self.ttl),
            )
            .await?;

        if let Some(reference) = reference {
            self.cache
                .set(
                    &execution_order_reference_key(&self.namespace, &execution.execution_id),
                    &reference.to_string(),
                    Some(self.ttl),
                )
                .await?;
        }

        Ok(())
    }

    async fn reject_reason(&self, order_id: i32) -> Result<String, ExternalBrokerClientError> {
        Ok(self
            .cache
            .get(&reject_reason_key(&self.namespace, order_id))
            .await?
            .unwrap_or_default())
    }
}

fn parse_order_reference(reference: &str) -> Result<Uuid, ExternalBrokerClientError> {
    Uuid::parse_str(reference).map_err(|_| {
        ExternalBrokerClientError::new(format!("invalid order reference: {reference}"))
    })
}

fn parse_optional_order_reference(
    reference: &str,
) -> Result<Option<Uuid>, ExternalBrokerClientError> {
    if reference.is_empty() {
        Ok(None)
    } else {
        parse_order_reference(reference).map(Some)
    }
}

fn row_error(
    kind: &str,
    id: impl Display,
    error: ExternalBrokerClientError,
) -> ExternalBrokerClientError {
    ExternalBrokerClientError::new(format!("{kind} {id}: {error}"))
}

fn cancellation_reason(status: &OrderStatusKind, reject_reason: &str) -> String {
    format!("order cancelled as {status}: {reject_reason}")
}

fn is_replay_trigger(event: &NoticeEvent) -> bool {
    match event {
        NoticeEvent::DroppedFrame(_) => false,
        // The order update stream reports the same reconnection.
        NoticeEvent::Gap(Gap::Reconnected) => false,
        NoticeEvent::Gap(_) => true,
        NoticeEvent::Notice(notice) => CONNECTIVITY_RESTORED_CODES.contains(&notice.code),
    }
}

fn is_snapshot_interruption(error: &ibapi::Error) -> bool {
    error.is_connection_lost()
        || matches!(
            error,
            ibapi::Error::Gap(_)
                | ibapi::Error::Timeout
                | ibapi::Error::TwsLinkLost
                | ibapi::Error::UnexpectedEndOfStream,
        )
}

async fn fetch_order_snapshot(
    client: &Client,
) -> Result<Option<OrderSnapshot>, ExternalBrokerClientError> {
    convert_snapshot_result(
        async {
            Ok(OrderSnapshot {
                open_orders: async {
                    client
                        .open_orders()
                        .await?
                        .collect_to_end_within(SNAPSHOT_TIMEOUT)
                        .await
                }
                .await
                .map_err(|error| ("open orders", error))?,
                completed_orders: async {
                    client
                        .completed_orders(ApiOnly::No)
                        .await?
                        .collect_to_end_within(SNAPSHOT_TIMEOUT)
                        .await
                }
                .await
                .map_err(|error| ("completed orders", error))?,
                executions: async {
                    client
                        .executions(ExecutionFilter {
                            last_n_days: EXECUTION_DAYS,
                            ..Default::default()
                        })
                        .await?
                        .collect_to_end_within(SNAPSHOT_TIMEOUT)
                        .await
                }
                .await
                .map_err(|error| ("executions", error))?,
            })
        }
        .await,
    )
}

fn convert_snapshot_result(
    result: Result<OrderSnapshot, (&str, ibapi::Error)>,
) -> Result<Option<OrderSnapshot>, ExternalBrokerClientError> {
    match result {
        Ok(snapshot) => Ok(Some(snapshot)),
        Err((listing, error)) if is_snapshot_interruption(&error) => {
            warn!(listing, %error, "order snapshot interrupted");

            Ok(None)
        }
        Err((listing, error)) => Err(ExternalBrokerClientError::new(format!(
            "{listing}: {error}"
        ))),
    }
}

fn convert_execution(execution: &IbExecution) -> Result<Execution, ExternalBrokerClientError> {
    let (id, revision) = split_execution_id(&execution.execution_id)?;
    let quantity = Decimal::try_from(execution.shares)?;

    if quantity <= Decimal::ZERO {
        Err(ExternalBrokerClientError::new(format!(
            "invalid execution quantity: {quantity}",
        )))
    } else {
        Ok(Execution::new(
            id.into(),
            revision,
            execution.price.try_into()?,
            quantity,
            convert_execution_time(&execution.time)?,
        ))
    }
}

fn convert_commission(
    report: &CommissionAndFeesReport,
) -> Result<ExecutionCommission, ExternalBrokerClientError> {
    let (id, revision) = split_execution_id(&report.execution_id)?;

    Ok(ExecutionCommission::new(
        id.into(),
        revision,
        Money::new(
            report.commission_and_fees.try_into()?,
            report.currency.parse()?,
        ),
    ))
}

fn split_execution_id(id: &str) -> Result<(&str, u32), ExternalBrokerClientError> {
    id.rsplit_once('.')
        .filter(|(id, _)| !id.is_empty())
        .and_then(|(id, revision)| Some((id, revision.parse().ok()?)))
        .ok_or_else(|| ExternalBrokerClientError::new(format!("invalid execution ID: {id}")))
}

fn convert_execution_time(time: &str) -> Result<Timestamp, ExternalBrokerClientError> {
    match WireTime::parse(time) {
        Some(WireTime::Utc(time)) => Ok(Timestamp::from_nanosecond(time.unix_timestamp_nanos())?),
        Some(WireTime::Zoned { local, zone }) => convert_time(local, &TimeZone::get(zone.trim())?),
        Some(WireTime::Other(_)) | None => Err(ExternalBrokerClientError::new(format!(
            "invalid execution time: {time}",
        ))),
    }
}

fn key(parts: &[&str]) -> String {
    cache_key(&[KEY_NAMESPACE, parts].concat())
}

fn account_key(namespace: &str, order_id: i32) -> String {
    key(&[namespace, ACCOUNT_KEY_KIND, &order_id.to_string()])
}

fn execution_key(namespace: &str, execution_id: &str) -> String {
    key(&[namespace, EXECUTION_KEY_KIND, execution_id])
}

fn execution_account_key(namespace: &str, execution_id: &str) -> String {
    key(&[namespace, EXECUTION_ACCOUNT_KEY_KIND, execution_id])
}

fn execution_order_reference_key(namespace: &str, execution_id: &str) -> String {
    key(&[namespace, EXECUTION_ORDER_REFERENCE_KEY_KIND, execution_id])
}

fn order_reference_key(namespace: &str, order_id: i32) -> String {
    key(&[namespace, ORDER_REFERENCE_KEY_KIND, &order_id.to_string()])
}

fn reject_reason_key(namespace: &str, order_id: i32) -> String {
    key(&[namespace, REJECT_REASON_KEY_KIND, &order_id.to_string()])
}

pub fn order_event_stream(
    client: Arc<Client>,
    subscription: Subscription<OrderUpdate>,
    cache: Arc<dyn Cache + Send + Sync>,
    namespace: String,
    ttl: Duration,
    accounts: Arc<BTreeMap<String, AccountId>>,
) -> OrderEventStream {
    process_order_inputs(
        subscription,
        client.notice_stream(),
        OrderUpdateHandler::new(cache, namespace, ttl, accounts, client.client_id()),
        move || {
            let client = client.clone();

            async move { fetch_order_snapshot(&client).await }
        },
    )
}

fn process_order_inputs<
    F: Future<Output = Result<Option<OrderSnapshot>, ExternalBrokerClientError>> + Send,
>(
    updates: impl Stream<Item = Result<SubscriptionItem<OrderUpdate>, ibapi::Error>> + Send + 'static,
    notices: impl Stream<Item = NoticeEvent> + Send + 'static,
    handler: OrderUpdateHandler,
    fetch_snapshot: impl Fn() -> F + Send + Sync + 'static,
) -> OrderEventStream {
    let handler = Arc::new(handler);
    let fetch_snapshot = Arc::new(fetch_snapshot);

    Box::pin(
        stream::once(ready(Some(OrderInput::Replay)))
            .chain(stream::select(
                // The order event stream ends with its order updates.
                updates
                    .map(|item| Some(OrderInput::Update(item.into())))
                    .chain(stream::once(ready(None))),
                notices.map(|event| Some(OrderInput::Notice(event))),
            ))
            .take_while(|input| ready(input.is_some()))
            .filter_map(ready)
            .then(move |input| {
                let handler = handler.clone();
                let fetch_snapshot = fetch_snapshot.clone();

                async move { handler.process(input, fetch_snapshot.as_ref()).await }
            })
            .map_ok(|entries| stream::iter(entries.into_iter().map(Ok)))
            .try_flatten(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ibapi::{
        notices::DroppedFrame,
        orders::{ExecutionData, Order, OrderBound, OrderData, OrderStatus},
    };
    use piccat_core::{Currency, MemoryCache};

    const TEST_TTL: Duration = Duration::from_secs(60);
    const TEST_NAMESPACE: &str = "live";
    const TEST_IB_ACCOUNT: &str = "DU0000000";
    const TEST_ACCOUNT: AccountId = AccountId::new(1);
    const OTHER_IB_ACCOUNT: &str = "DU0000001";
    const OTHER_ACCOUNT: AccountId = AccountId::new(2);
    const TEST_CLIENT_ID: i32 = 1;
    const TEST_ORDER_REFERENCE: Uuid = Uuid::from_u128(1);

    fn test_accounts() -> Arc<BTreeMap<String, AccountId>> {
        BTreeMap::from([
            (TEST_IB_ACCOUNT.to_owned(), TEST_ACCOUNT),
            (OTHER_IB_ACCOUNT.to_owned(), OTHER_ACCOUNT),
        ])
        .into()
    }

    fn create_handler() -> OrderUpdateHandler {
        OrderUpdateHandler::new(
            Arc::new(MemoryCache::new()),
            TEST_NAMESPACE.to_owned(),
            TEST_TTL,
            test_accounts(),
            TEST_CLIENT_ID,
        )
    }

    fn status_update(order_id: i32, status: OrderStatusKind) -> OrderUpdate {
        OrderUpdate::OrderStatus(OrderStatus {
            order_id,
            status,
            ..Default::default()
        })
    }

    fn sample_execution() -> IbExecution {
        IbExecution {
            order_id: 7,
            execution_id: "foo.01".into(),
            account: TEST_IB_ACCOUNT.into(),
            price: 150.25,
            shares: 4.0,
            time: "20261223-14:30:00Z".into(),
            ..Default::default()
        }
    }

    fn execution_update(order_id: i32, execution_id: &str) -> OrderUpdate {
        execution_for_account(order_id, execution_id, TEST_IB_ACCOUNT)
    }

    fn execution_for_account(order_id: i32, execution_id: &str, account: &str) -> OrderUpdate {
        OrderUpdate::ExecutionData(ExecutionData {
            execution: IbExecution {
                order_id,
                execution_id: execution_id.into(),
                account: account.into(),
                ..sample_execution()
            },
            ..Default::default()
        })
    }

    fn execution_with_reference(order_id: i32, execution_id: &str, reference: &str) -> OrderUpdate {
        OrderUpdate::ExecutionData(ExecutionData {
            execution: IbExecution {
                order_id,
                execution_id: execution_id.into(),
                order_ref: reference.into(),
                ..sample_execution()
            },
            ..Default::default()
        })
    }

    fn execution(id: &str, revision: u32) -> OrderEventValue {
        OrderEventValue::Execution(Execution::new(
            id.into(),
            revision,
            Decimal::new(15025, 2),
            Decimal::new(4, 0),
            "2026-12-23T14:30:00Z".parse().unwrap(),
        ))
    }

    fn commission_update(execution_id: &str, commission: f64, currency: &str) -> OrderUpdate {
        OrderUpdate::CommissionAndFeesReport(CommissionAndFeesReport {
            execution_id: execution_id.into(),
            commission_and_fees: commission,
            currency: currency.into(),
            ..Default::default()
        })
    }

    fn open_order_update(order_id: i32, reject_reason: &str) -> OrderUpdate {
        open_order_for_account(order_id, reject_reason, TEST_IB_ACCOUNT)
    }

    fn open_order_for_account(order_id: i32, reject_reason: &str, account: &str) -> OrderUpdate {
        OrderUpdate::OpenOrder(OrderData {
            order: Order {
                order_id,
                account: account.into(),
                ..Default::default()
            },
            order_state: OrderState {
                reject_reason: reject_reason.into(),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn open_order_with_reference(order_id: i32, reference: &str) -> OrderUpdate {
        OrderUpdate::OpenOrder(OrderData {
            order: Order {
                order_id,
                account: TEST_IB_ACCOUNT.into(),
                order_ref: reference.into(),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn what_if_order_update(order_id: i32) -> OrderUpdate {
        OrderUpdate::OpenOrder(OrderData {
            order: Order {
                order_id,
                account: TEST_IB_ACCOUNT.to_owned(),
                what_if: true,
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn notice(request_id: Option<i32>, code: i32, message: &str) -> Notice {
        Notice {
            request_id,
            code,
            message: message.into(),
            error_time: None,
            advanced_order_reject_json: Default::default(),
        }
    }

    fn snapshot_order(order_id: i32, client_id: i32) -> Order {
        Order {
            order_id,
            client_id,
            account: TEST_IB_ACCOUNT.into(),
            order_ref: TEST_ORDER_REFERENCE.to_string(),
            ..Default::default()
        }
    }

    fn snapshot_open_order(order_id: i32, client_id: i32, reject_reason: &str) -> Orders {
        Orders::OpenOrder(OrderData {
            order: snapshot_order(order_id, client_id),
            order_state: OrderState {
                reject_reason: reject_reason.into(),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn snapshot_order_status(order_id: i32, client_id: i32, status: OrderStatusKind) -> Orders {
        Orders::OrderStatus(OrderStatus {
            order_id,
            client_id,
            status,
            ..Default::default()
        })
    }

    fn completed_order(
        order_id: i32,
        client_id: i32,
        status: OrderStatusKind,
        completed_status: &str,
    ) -> CompletedOrder {
        CompletedOrder {
            order: snapshot_order(order_id, client_id),
            order_state: OrderState {
                status,
                completed_status: completed_status.into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn snapshot_execution(order_id: i32, client_id: i32, execution_id: &str) -> Executions {
        Executions::ExecutionData(ExecutionData {
            execution: IbExecution {
                order_id,
                client_id,
                execution_id: execution_id.into(),
                order_ref: TEST_ORDER_REFERENCE.to_string(),
                ..sample_execution()
            },
            ..Default::default()
        })
    }

    fn snapshot_commission(execution_id: &str) -> Executions {
        Executions::CommissionAndFeesReport(CommissionAndFeesReport {
            execution_id: execution_id.into(),
            commission_and_fees: 1.5,
            currency: "USD".into(),
            ..Default::default()
        })
    }

    fn snapshot_entry(order_id: i32, event: OrderEventValue) -> OrderEventEntry {
        OrderEventEntry {
            account: TEST_ACCOUNT,
            external_id: order_id.to_string(),
            order_id: Some(TEST_ORDER_REFERENCE),
            event,
            replayed: true,
        }
    }

    fn sample_snapshot() -> OrderSnapshot {
        OrderSnapshot {
            completed_orders: vec![completed_order(
                3,
                TEST_CLIENT_ID,
                OrderStatusKind::Cancelled,
                "Cancelled by Trader",
            )],
            ..Default::default()
        }
    }

    fn sample_snapshot_cancellation() -> OrderEventEntry {
        snapshot_entry(
            3,
            OrderEventValue::Cancellation {
                reason: "order cancelled as Cancelled: ".into(),
            },
        )
    }

    async fn fetch_sample_snapshot() -> Result<Option<OrderSnapshot>, ExternalBrokerClientError> {
        Ok(Some(sample_snapshot()))
    }

    async fn panic_on_fetch() -> Result<Option<OrderSnapshot>, ExternalBrokerClientError> {
        panic!("unexpected snapshot fetch")
    }

    #[tokio::test]
    async fn skip_submitted_and_filled_statuses() {
        for status in [OrderStatusKind::Submitted, OrderStatusKind::Filled] {
            assert!(
                create_handler()
                    .handle(status_update(1, status))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn skip_order_bound() {
        assert!(
            create_handler()
                .handle(OrderUpdate::OrderBound(OrderBound {
                    perm_id: 42,
                    client_id: 1,
                    order_id: 7,
                }))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn emit_cancellation_for_cancelled_statuses() {
        for (status, reason) in [
            (OrderStatusKind::Cancelled, "order cancelled as Cancelled: "),
            (
                OrderStatusKind::ApiCancelled,
                "order cancelled as ApiCancelled: ",
            ),
        ] {
            let handler = create_handler();

            handler.handle(open_order_update(9, "")).await.unwrap();

            assert_eq!(
                handler.handle(status_update(9, status)).await.unwrap(),
                Some(OrderEventEntry {
                    account: TEST_ACCOUNT,
                    external_id: "9".into(),
                    order_id: None,
                    event: OrderEventValue::Cancellation {
                        reason: reason.into(),
                    },
                    replayed: false,
                }),
            );
        }
    }

    #[tokio::test]
    async fn emit_cancellation_with_open_order_reject_reason() {
        let handler = create_handler();

        handler
            .handle(open_order_update(16, "Margin requirement not met"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(16, OrderStatusKind::Cancelled))
                .await
                .unwrap()
                .unwrap()
                .event,
            OrderEventValue::Cancellation {
                reason: "order cancelled as Cancelled: Margin requirement not met".into(),
            },
        );
    }

    #[tokio::test]
    async fn isolate_reject_reason_by_order_id() {
        let handler = create_handler();

        handler
            .handle(open_order_update(18, "Reason for order 18"))
            .await
            .unwrap();
        handler.handle(open_order_update(19, "")).await.unwrap();

        assert_eq!(
            handler
                .handle(status_update(19, OrderStatusKind::Cancelled))
                .await
                .unwrap()
                .unwrap()
                .event,
            OrderEventValue::Cancellation {
                reason: "order cancelled as Cancelled: ".into(),
            },
        );
    }

    #[tokio::test]
    async fn skip_cancellation_without_known_account() {
        assert_eq!(
            create_handler()
                .handle(status_update(9, OrderStatusKind::Cancelled))
                .await
                .unwrap(),
            None,
        );
    }

    #[tokio::test]
    async fn skip_cancellation_for_unmanaged_account() {
        let handler = create_handler();

        handler
            .handle(open_order_for_account(5, "", "DU999999"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(5, OrderStatusKind::Cancelled))
                .await
                .unwrap(),
            None,
        );
    }

    #[tokio::test]
    async fn emit_execution() {
        assert_eq!(
            create_handler()
                .handle(execution_update(7, "0000e1a7.6b0717ad.01.01"))
                .await
                .unwrap(),
            Some(OrderEventEntry {
                account: TEST_ACCOUNT,
                external_id: "7".into(),
                order_id: None,
                event: execution("0000e1a7.6b0717ad.01", 1),
                replayed: false,
            }),
        );
    }

    #[tokio::test]
    async fn emit_corrected_execution() {
        assert_eq!(
            create_handler()
                .handle(execution_update(7, "0000e1a7.6b0717ad.01.02"))
                .await
                .unwrap()
                .unwrap()
                .event,
            execution("0000e1a7.6b0717ad.01", 2),
        );
    }

    #[tokio::test]
    async fn fail_execution_without_revision() {
        assert_eq!(
            create_handler()
                .handle(execution_update(7, "foo"))
                .await
                .unwrap_err()
                .to_string(),
            "execution foo: invalid execution ID: foo",
        );
    }

    #[tokio::test]
    async fn tag_execution_with_per_order_account() {
        let account = AccountId::new(20);

        assert_eq!(
            OrderUpdateHandler::new(
                Arc::new(MemoryCache::new()),
                TEST_NAMESPACE.to_owned(),
                TEST_TTL,
                BTreeMap::from([
                    ("DU111".to_owned(), AccountId::new(10)),
                    ("DU222".to_owned(), account),
                ])
                .into(),
                TEST_CLIENT_ID,
            )
            .handle(execution_for_account(5, "foo.01", "DU222"))
            .await
            .unwrap()
            .unwrap()
            .account,
            account,
        );
    }

    #[tokio::test]
    async fn fail_execution_for_unmanaged_account() {
        assert_eq!(
            create_handler()
                .handle(execution_for_account(5, "foo.01", "DU999999"))
                .await
                .unwrap_err()
                .to_string(),
            "execution foo.01: no known account",
        );
    }

    #[tokio::test]
    async fn fail_execution_without_id() {
        let cache = Arc::new(MemoryCache::new());

        assert_eq!(
            OrderUpdateHandler::new(
                cache.clone(),
                TEST_NAMESPACE.to_owned(),
                TEST_TTL,
                test_accounts(),
                TEST_CLIENT_ID,
            )
            .handle(execution_update(7, ".01"))
            .await
            .unwrap_err()
            .to_string(),
            "execution .01: invalid execution ID: .01",
        );
        assert!(
            cache
                .get(&execution_key(TEST_NAMESPACE, ".01"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn emit_commission() {
        let handler = create_handler();

        handler
            .handle(execution_update(7, "0000e1a7.6b0717ad.01.01"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(commission_update("0000e1a7.6b0717ad.01.01", 1.25, "USD"))
                .await
                .unwrap(),
            Some(OrderEventEntry {
                account: TEST_ACCOUNT,
                external_id: "7".into(),
                order_id: None,
                event: OrderEventValue::Commission(ExecutionCommission::new(
                    "0000e1a7.6b0717ad.01".into(),
                    1,
                    Money::new(Decimal::new(125, 2), Currency::Usd),
                )),
                replayed: false,
            }),
        );
    }

    #[tokio::test]
    async fn emit_negative_commission() {
        let handler = create_handler();

        handler.handle(execution_update(7, "foo.01")).await.unwrap();

        assert_eq!(
            handler
                .handle(commission_update("foo.01", -0.25, "USD"))
                .await
                .unwrap()
                .unwrap()
                .event,
            OrderEventValue::Commission(ExecutionCommission::new(
                "foo".into(),
                1,
                Money::new(Decimal::new(-25, 2), Currency::Usd),
            )),
        );
    }

    #[tokio::test]
    async fn fail_commission_without_revision() {
        let cache = Arc::new(MemoryCache::new());

        cache
            .set(&execution_key(TEST_NAMESPACE, "foo"), "7", None)
            .await
            .unwrap();

        assert_eq!(
            OrderUpdateHandler::new(
                cache,
                TEST_NAMESPACE.to_owned(),
                TEST_TTL,
                test_accounts(),
                TEST_CLIENT_ID,
            )
            .handle(commission_update("foo", 1.25, "USD"))
            .await
            .unwrap_err()
            .to_string(),
            "commission report for execution foo: invalid execution ID: foo",
        );
    }

    #[tokio::test]
    async fn emit_commission_for_each_report() {
        let handler = create_handler();

        handler
            .handle(execution_update(11, "foo.01"))
            .await
            .unwrap();

        for _ in 0..2 {
            assert_eq!(
                handler
                    .handle(commission_update("foo.01", 1.25, "USD"))
                    .await
                    .unwrap()
                    .unwrap()
                    .event,
                OrderEventValue::Commission(ExecutionCommission::new(
                    "foo".into(),
                    1,
                    Money::new(Decimal::new(125, 2), Currency::Usd),
                )),
            );
        }
    }

    #[tokio::test]
    async fn emit_commissions_in_different_currencies() {
        let handler = create_handler();

        handler
            .handle(execution_update(10, "foo.01"))
            .await
            .unwrap();
        handler
            .handle(execution_update(10, "bar.01"))
            .await
            .unwrap();

        for (execution_id, currency) in [("foo", Currency::Usd), ("bar", Currency::Eur)] {
            assert_eq!(
                handler
                    .handle(commission_update(
                        &format!("{execution_id}.01"),
                        1.0,
                        &currency.to_string(),
                    ))
                    .await
                    .unwrap()
                    .unwrap()
                    .event,
                OrderEventValue::Commission(ExecutionCommission::new(
                    execution_id.into(),
                    1,
                    Money::new(Decimal::new(1, 0), currency),
                )),
            );
        }
    }

    #[tokio::test]
    async fn skip_commission_without_execution() {
        assert!(
            create_handler()
                .handle(commission_update("foo.01", 1.0, "USD"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn fail_commission_in_unknown_currency() {
        let handler = create_handler();

        handler.handle(execution_update(7, "foo.01")).await.unwrap();

        assert_eq!(
            handler
                .handle(commission_update("foo.01", 1.0, "FOO"))
                .await
                .unwrap_err()
                .to_string(),
            "commission report for execution foo.01: unknown currency: FOO",
        );
    }

    #[tokio::test]
    async fn skip_open_order() {
        assert!(
            create_handler()
                .handle(open_order_update(40, ""))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn store_reject_reason_in_cache() {
        let cache = Arc::new(MemoryCache::new());
        let handler = OrderUpdateHandler::new(
            cache.clone(),
            TEST_NAMESPACE.to_owned(),
            TEST_TTL,
            test_accounts(),
            TEST_CLIENT_ID,
        );

        handler
            .handle(open_order_update(40, "Margin requirement not met"))
            .await
            .unwrap();

        assert_eq!(
            cache
                .get(&reject_reason_key(TEST_NAMESPACE, 40))
                .await
                .unwrap()
                .as_deref(),
            Some("Margin requirement not met"),
        );
    }

    #[tokio::test]
    async fn skip_what_if_order() {
        let cache = Arc::new(MemoryCache::new());

        assert!(
            OrderUpdateHandler::new(
                cache.clone(),
                TEST_NAMESPACE.to_owned(),
                TEST_TTL,
                test_accounts(),
                TEST_CLIENT_ID,
            )
            .handle(what_if_order_update(41))
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            cache
                .get(&account_key(TEST_NAMESPACE, 41))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .get(&reject_reason_key(TEST_NAMESPACE, 41))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn skip_informational_notice() {
        assert!(
            create_handler()
                .handle_notice(&notice(Some(1), 202, "Order Canceled - reason:"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn emit_rejection_for_order_error() {
        let handler = create_handler();

        handler.handle(open_order_update(50, "")).await.unwrap();

        assert_eq!(
            handler
                .handle_notice(&notice(Some(50), 201, "Order rejected - reason:foo"))
                .await
                .unwrap(),
            Some(OrderEventEntry {
                account: TEST_ACCOUNT,
                external_id: "50".into(),
                order_id: None,
                event: OrderEventValue::Rejection {
                    reason: "order update error 201: Order rejected - reason:foo".into(),
                },
                replayed: false,
            }),
        );
    }

    #[tokio::test]
    async fn skip_order_error_for_unknown_order() {
        assert!(
            create_handler()
                .handle_notice(&notice(Some(51), 201, "Order rejected - reason:foo"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn skip_order_error_for_unmanaged_account() {
        let handler = create_handler();

        handler
            .handle(open_order_for_account(52, "", "DU999999"))
            .await
            .unwrap();

        assert!(
            handler
                .handle_notice(&notice(Some(52), 201, "Order rejected - reason:foo"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn skip_order_error_for_what_if_order() {
        let handler = create_handler();

        handler.handle(what_if_order_update(53)).await.unwrap();

        assert!(
            handler
                .handle_notice(&notice(Some(53), 201, "Order rejected - reason:foo"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn fail_on_error_without_order() {
        assert!(
            create_handler()
                .handle_notice(&notice(None, 504, "Not connected"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn emit_order_id_from_open_order() {
        let handler = create_handler();

        handler
            .handle(open_order_with_reference(
                60,
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(60, OrderStatusKind::Cancelled))
                .await
                .unwrap()
                .unwrap()
                .order_id,
            Some(TEST_ORDER_REFERENCE),
        );
    }

    #[tokio::test]
    async fn emit_order_id_from_execution() {
        assert_eq!(
            create_handler()
                .handle(execution_with_reference(
                    61,
                    "foo.01",
                    &TEST_ORDER_REFERENCE.to_string(),
                ))
                .await
                .unwrap()
                .unwrap()
                .order_id,
            Some(TEST_ORDER_REFERENCE),
        );
    }

    #[tokio::test]
    async fn emit_order_id_for_commission() {
        let handler = create_handler();

        handler
            .handle(execution_with_reference(
                62,
                "foo.01",
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(commission_update("foo.01", 1.25, "USD"))
                .await
                .unwrap()
                .unwrap()
                .order_id,
            Some(TEST_ORDER_REFERENCE),
        );
    }

    #[tokio::test]
    async fn emit_order_id_for_rejection() {
        let handler = create_handler();

        handler
            .handle(open_order_with_reference(
                63,
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle_notice(&notice(Some(63), 201, "Order rejected - reason:foo"))
                .await
                .unwrap()
                .unwrap()
                .order_id,
            Some(TEST_ORDER_REFERENCE),
        );
    }

    #[tokio::test]
    async fn keep_order_id_for_execution_without_reference() {
        let handler = create_handler();

        handler
            .handle(open_order_with_reference(
                64,
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(execution_update(64, "foo.01"))
                .await
                .unwrap()
                .unwrap()
                .order_id,
            Some(TEST_ORDER_REFERENCE),
        );
    }

    #[tokio::test]
    async fn fail_on_invalid_order_reference() {
        for (update, message) in [
            (
                open_order_with_reference(65, "foo"),
                "order 65: invalid order reference: foo",
            ),
            (
                execution_with_reference(65, "foo.01", "foo"),
                "execution foo.01: invalid order reference: foo",
            ),
        ] {
            assert_eq!(
                create_handler()
                    .handle(update)
                    .await
                    .unwrap_err()
                    .to_string(),
                message,
            );
        }
    }

    #[tokio::test]
    async fn fail_on_invalid_order_reference_in_completed_order() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![CompletedOrder {
                        order: Order {
                            order_ref: "foo".into(),
                            ..snapshot_order(3, TEST_CLIENT_ID)
                        },
                        ..completed_order(
                            3,
                            TEST_CLIENT_ID,
                            OrderStatusKind::Cancelled,
                            "Cancelled by Trader",
                        )
                    }],
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .to_string(),
            "order 3: invalid order reference: foo",
        );
    }

    #[tokio::test]
    async fn name_failing_rows_in_replay_errors() {
        for (snapshot, message) in [
            (
                OrderSnapshot {
                    executions: vec![Executions::ExecutionData(ExecutionData {
                        execution: IbExecution {
                            client_id: TEST_CLIENT_ID,
                            time: "foo".into(),
                            ..sample_execution()
                        },
                        ..Default::default()
                    })],
                    ..Default::default()
                },
                "execution foo.01: invalid execution time: foo",
            ),
            (
                OrderSnapshot {
                    executions: vec![
                        snapshot_execution(7, TEST_CLIENT_ID, "foo.01"),
                        Executions::CommissionAndFeesReport(CommissionAndFeesReport {
                            execution_id: "foo.01".into(),
                            currency: "FOO".into(),
                            ..Default::default()
                        }),
                    ],
                    ..Default::default()
                },
                "commission report for execution foo.01: unknown currency: FOO",
            ),
            (
                OrderSnapshot {
                    completed_orders: vec![CompletedOrder {
                        order: Order {
                            account: "DU999999".into(),
                            ..snapshot_order(3, TEST_CLIENT_ID)
                        },
                        ..completed_order(
                            3,
                            TEST_CLIENT_ID,
                            OrderStatusKind::Cancelled,
                            "Cancelled by Trader",
                        )
                    }],
                    ..Default::default()
                },
                "order 3: unknown account: DU999999",
            ),
        ] {
            assert_eq!(
                create_handler()
                    .handle_snapshot(snapshot)
                    .await
                    .unwrap_err()
                    .to_string(),
                message,
            );
        }
    }

    #[tokio::test]
    async fn replay_nothing_for_empty_snapshot() {
        assert_eq!(
            create_handler()
                .handle_snapshot(Default::default())
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn replay_cancellation_from_open_orders() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    open_orders: vec![
                        snapshot_open_order(2, TEST_CLIENT_ID, "foo"),
                        snapshot_order_status(2, TEST_CLIENT_ID, OrderStatusKind::Cancelled),
                    ],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [snapshot_entry(
                2,
                OrderEventValue::Cancellation {
                    reason: "order cancelled as Cancelled: foo".into(),
                },
            )],
        );
    }

    #[tokio::test]
    async fn skip_open_orders_of_other_clients() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    open_orders: vec![
                        snapshot_open_order(2, TEST_CLIENT_ID + 1, ""),
                        snapshot_order_status(2, TEST_CLIENT_ID + 1, OrderStatusKind::Cancelled),
                    ],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn refill_cache_from_open_orders() {
        let handler = create_handler();

        handler
            .handle_snapshot(OrderSnapshot {
                open_orders: vec![snapshot_open_order(2, TEST_CLIENT_ID, "foo")],
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(2, OrderStatusKind::Cancelled))
                .await
                .unwrap(),
            Some(OrderEventEntry {
                replayed: false,
                ..snapshot_entry(
                    2,
                    OrderEventValue::Cancellation {
                        reason: "order cancelled as Cancelled: foo".into(),
                    },
                )
            }),
        );
    }

    #[tokio::test]
    async fn keep_cached_order_state_on_replay() {
        let handler = create_handler();
        let reference = Uuid::now_v7();
        let order = Order {
            account: OTHER_IB_ACCOUNT.into(),
            order_ref: reference.to_string(),
            ..snapshot_order(2, TEST_CLIENT_ID)
        };
        let entry = |event| OrderEventEntry {
            account: OTHER_ACCOUNT,
            external_id: "2".into(),
            order_id: Some(reference),
            event,
            replayed: true,
        };

        handler
            .handle(open_order_with_reference(
                2,
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![CompletedOrder {
                        order: order.clone(),
                        ..completed_order(
                            2,
                            TEST_CLIENT_ID,
                            OrderStatusKind::Cancelled,
                            "Cancelled by Trader",
                        )
                    }],
                    executions: vec![
                        Executions::ExecutionData(ExecutionData {
                            execution: IbExecution {
                                order_id: 2,
                                client_id: TEST_CLIENT_ID,
                                account: order.account,
                                order_ref: order.order_ref,
                                ..sample_execution()
                            },
                            ..Default::default()
                        }),
                        snapshot_commission("foo.01"),
                    ],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [
                entry(execution("foo", 1)),
                entry(OrderEventValue::Commission(ExecutionCommission::new(
                    "foo".into(),
                    1,
                    Money::new(Decimal::new(15, 1), Currency::Usd),
                ))),
                entry(OrderEventValue::Cancellation {
                    reason: "order cancelled as Cancelled: ".into(),
                }),
            ],
        );
        assert_eq!(
            handler
                .handle(status_update(2, OrderStatusKind::Cancelled))
                .await
                .unwrap(),
            Some(OrderEventEntry {
                replayed: false,
                ..snapshot_entry(
                    2,
                    OrderEventValue::Cancellation {
                        reason: "order cancelled as Cancelled: ".into(),
                    },
                )
            }),
        );
    }

    #[tokio::test]
    async fn skip_cached_order_reference_on_replay() {
        let handler = create_handler();

        handler
            .handle(open_order_with_reference(
                2,
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![CompletedOrder {
                        order: Order {
                            order_ref: "".into(),
                            ..snapshot_order(2, TEST_CLIENT_ID)
                        },
                        ..completed_order(
                            2,
                            TEST_CLIENT_ID,
                            OrderStatusKind::Cancelled,
                            "Cancelled by Trader",
                        )
                    }],
                    executions: vec![
                        Executions::ExecutionData(ExecutionData {
                            execution: IbExecution {
                                order_id: 2,
                                client_id: TEST_CLIENT_ID,
                                ..sample_execution()
                            },
                            ..Default::default()
                        }),
                        snapshot_commission("foo.01"),
                    ],
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_iter()
                .map(|entry| entry.order_id)
                .collect::<Vec<_>>(),
            [None, None, None],
        );
    }

    #[tokio::test]
    async fn skip_live_cancellation_of_replayed_completed_order() {
        let handler = create_handler();

        assert_eq!(
            handler.handle_snapshot(sample_snapshot()).await.unwrap(),
            [sample_snapshot_cancellation()],
        );
        assert_eq!(
            handler
                .handle(status_update(3, OrderStatusKind::Cancelled))
                .await
                .unwrap(),
            None,
        );
    }

    #[tokio::test]
    async fn replay_cancellation_from_completed_orders() {
        assert_eq!(
            create_handler()
                .handle_snapshot(sample_snapshot())
                .await
                .unwrap(),
            [sample_snapshot_cancellation()],
        );
    }

    #[tokio::test]
    async fn replay_api_cancellation_from_completed_orders() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![completed_order(
                        3,
                        TEST_CLIENT_ID,
                        OrderStatusKind::ApiCancelled,
                        "Cancelled by System: foo",
                    )],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [snapshot_entry(
                3,
                OrderEventValue::Cancellation {
                    reason: "order cancelled as ApiCancelled: ".into(),
                },
            )],
        );
    }

    #[tokio::test]
    async fn replay_rejection_from_completed_orders() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![completed_order(
                        3,
                        TEST_CLIENT_ID,
                        OrderStatusKind::Cancelled,
                        "Rejected by System: No Trading Permission",
                    )],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [snapshot_entry(
                3,
                OrderEventValue::Rejection {
                    reason: "Rejected by System: No Trading Permission".into(),
                },
            )],
        );
    }

    #[tokio::test]
    async fn skip_filled_completed_orders() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![completed_order(
                        3,
                        TEST_CLIENT_ID,
                        OrderStatusKind::Filled,
                        "Filled",
                    )],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn skip_completed_orders_of_other_clients() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![completed_order(
                        3,
                        TEST_CLIENT_ID + 1,
                        OrderStatusKind::Cancelled,
                        "Cancelled by Trader",
                    )],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn skip_completed_orders_without_order_id() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![completed_order(
                        0,
                        TEST_CLIENT_ID,
                        OrderStatusKind::Cancelled,
                        "Cancelled by Trader",
                    )],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn skip_what_if_completed_orders() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    completed_orders: vec![CompletedOrder {
                        order: Order {
                            what_if: true,
                            ..snapshot_order(3, TEST_CLIENT_ID)
                        },
                        ..completed_order(
                            3,
                            TEST_CLIENT_ID,
                            OrderStatusKind::Cancelled,
                            "Rejected by System: foo",
                        )
                    }],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn replay_executions_before_commissions() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    executions: vec![
                        snapshot_commission("foo.01"),
                        snapshot_execution(7, TEST_CLIENT_ID, "foo.01"),
                    ],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [
                snapshot_entry(7, execution("foo", 1)),
                snapshot_entry(
                    7,
                    OrderEventValue::Commission(ExecutionCommission::new(
                        "foo".into(),
                        1,
                        Money::new(Decimal::new(15, 1), Currency::Usd),
                    )),
                ),
            ],
        );
    }

    #[tokio::test]
    async fn resolve_live_commission_of_replayed_execution() {
        let handler = create_handler();
        let reference = Uuid::from_u128(2);

        handler
            .handle(open_order_with_reference(
                7,
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();
        handler
            .handle_snapshot(OrderSnapshot {
                executions: vec![Executions::ExecutionData(ExecutionData {
                    execution: IbExecution {
                        client_id: TEST_CLIENT_ID,
                        account: OTHER_IB_ACCOUNT.into(),
                        order_ref: reference.to_string(),
                        ..sample_execution()
                    },
                    ..Default::default()
                })],
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(commission_update("foo.01", 1.5, "USD"))
                .await
                .unwrap(),
            Some(OrderEventEntry {
                account: OTHER_ACCOUNT,
                external_id: "7".into(),
                order_id: Some(reference),
                event: OrderEventValue::Commission(ExecutionCommission::new(
                    "foo".into(),
                    1,
                    Money::new(Decimal::new(15, 1), Currency::Usd),
                )),
                replayed: false,
            }),
        );
    }

    #[tokio::test]
    async fn keep_cached_execution_reference_on_replay() {
        let handler = create_handler();

        handler
            .handle(execution_with_reference(
                7,
                "foo.01",
                &TEST_ORDER_REFERENCE.to_string(),
            ))
            .await
            .unwrap();
        handler
            .handle_snapshot(OrderSnapshot {
                executions: vec![Executions::ExecutionData(ExecutionData {
                    execution: IbExecution {
                        client_id: TEST_CLIENT_ID,
                        ..sample_execution()
                    },
                    ..Default::default()
                })],
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(commission_update("foo.01", 1.5, "USD"))
                .await
                .unwrap()
                .unwrap()
                .order_id,
            Some(TEST_ORDER_REFERENCE),
        );
    }

    #[tokio::test]
    async fn skip_executions_of_other_clients() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    executions: vec![
                        snapshot_execution(7, TEST_CLIENT_ID + 1, "foo.01"),
                        snapshot_commission("foo.01"),
                    ],
                    ..Default::default()
                })
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn replay_open_orders_executions_and_completed_orders_in_order() {
        assert_eq!(
            create_handler()
                .handle_snapshot(OrderSnapshot {
                    open_orders: vec![
                        snapshot_open_order(2, TEST_CLIENT_ID, ""),
                        snapshot_order_status(2, TEST_CLIENT_ID, OrderStatusKind::Cancelled),
                    ],
                    completed_orders: sample_snapshot().completed_orders,
                    executions: vec![snapshot_execution(7, TEST_CLIENT_ID, "foo.01")],
                })
                .await
                .unwrap(),
            [
                snapshot_entry(
                    2,
                    OrderEventValue::Cancellation {
                        reason: "order cancelled as Cancelled: ".into(),
                    },
                ),
                snapshot_entry(7, execution("foo", 1)),
                sample_snapshot_cancellation(),
            ],
        );
    }

    #[tokio::test]
    async fn replay_on_start() {
        assert_eq!(
            create_handler()
                .process(OrderInput::Replay, fetch_sample_snapshot)
                .await
                .unwrap(),
            [sample_snapshot_cancellation()],
        );
    }

    #[tokio::test]
    async fn replay_on_order_update_gap() {
        for gap in [Gap::Lagged { skipped: 1 }, Gap::Reconnected] {
            assert_eq!(
                create_handler()
                    .process(
                        OrderInput::Update(Ok(SubscriptionItem::Gap(gap)).into()),
                        fetch_sample_snapshot,
                    )
                    .await
                    .unwrap(),
                [sample_snapshot_cancellation()],
            );
        }
    }

    #[tokio::test]
    async fn replay_on_restored_connectivity() {
        for code in [1101, 1102] {
            assert_eq!(
                create_handler()
                    .process(
                        OrderInput::Notice(NoticeEvent::Notice(notice(None, code, "restored"))),
                        fetch_sample_snapshot,
                    )
                    .await
                    .unwrap(),
                [sample_snapshot_cancellation()],
            );
        }
    }

    #[tokio::test]
    async fn replay_on_notice_gap() {
        assert_eq!(
            create_handler()
                .process(
                    OrderInput::Notice(NoticeEvent::Gap(Gap::Lagged { skipped: 1 })),
                    fetch_sample_snapshot,
                )
                .await
                .unwrap(),
            [sample_snapshot_cancellation()],
        );
    }

    #[tokio::test]
    async fn skip_replay_on_other_notices() {
        for event in [
            NoticeEvent::Notice(notice(None, 1100, "lost")),
            NoticeEvent::Notice(notice(None, 2104, "farm connection is OK")),
            NoticeEvent::Gap(Gap::Reconnected),
            NoticeEvent::DroppedFrame(DroppedFrame::UnknownType { message_id: None }),
        ] {
            assert_eq!(
                create_handler()
                    .process(OrderInput::Notice(event), panic_on_fetch)
                    .await
                    .unwrap(),
                [],
            );
        }
    }

    #[tokio::test]
    async fn skip_interrupted_replay() {
        assert_eq!(
            create_handler()
                .process(OrderInput::Replay, || ready(Ok(None)))
                .await
                .unwrap(),
            [],
        );
    }

    #[tokio::test]
    async fn fail_replay_on_snapshot_error() {
        assert_eq!(
            create_handler()
                .process(OrderInput::Replay, || ready(Err(
                    ExternalBrokerClientError::new("foo"),
                )))
                .await,
            Err(ExternalBrokerClientError::new("foo")),
        );
    }

    #[tokio::test]
    async fn process_order_update() {
        assert_eq!(
            create_handler()
                .process(
                    OrderInput::Update(
                        Ok(SubscriptionItem::Data(execution_update(7, "foo.01"))).into(),
                    ),
                    panic_on_fetch,
                )
                .await
                .unwrap(),
            [OrderEventEntry {
                account: TEST_ACCOUNT,
                external_id: "7".into(),
                order_id: None,
                event: execution("foo", 1),
                replayed: false,
            }],
        );
    }

    #[tokio::test]
    async fn fail_on_order_update_error() {
        assert!(
            create_handler()
                .process(
                    OrderInput::Update(Err(ibapi::Error::Shutdown).into()),
                    panic_on_fetch,
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn replay_before_order_updates() {
        assert_eq!(
            process_order_inputs(
                stream::iter([Ok(SubscriptionItem::Data(execution_update(7, "foo.01")))]),
                stream::pending(),
                create_handler(),
                fetch_sample_snapshot,
            )
            .collect::<Vec<_>>()
            .await,
            [
                Ok(sample_snapshot_cancellation()),
                Ok(OrderEventEntry {
                    account: TEST_ACCOUNT,
                    external_id: "7".into(),
                    order_id: None,
                    event: execution("foo", 1),
                    replayed: false,
                }),
            ],
        );
    }

    #[tokio::test]
    async fn replay_on_notice_in_stream() {
        assert_eq!(
            process_order_inputs(
                stream::pending(),
                stream::iter([NoticeEvent::Notice(notice(None, 1102, "restored"))]),
                create_handler(),
                fetch_sample_snapshot,
            )
            .take(2)
            .collect::<Vec<_>>()
            .await,
            [
                Ok(sample_snapshot_cancellation()),
                Ok(sample_snapshot_cancellation()),
            ],
        );
    }

    #[tokio::test]
    async fn continue_after_order_update_error() {
        assert_eq!(
            process_order_inputs(
                stream::iter([
                    Err(ibapi::Error::Shutdown),
                    Ok(SubscriptionItem::Data(execution_update(7, "foo.01"))),
                ]),
                stream::pending(),
                create_handler(),
                || ready(Ok(None)),
            )
            .map(|result| result.is_ok())
            .collect::<Vec<_>>()
            .await,
            [false, true],
        );
    }

    #[test]
    fn interrupt_snapshot_on_transient_errors() {
        for error in [
            ibapi::Error::ConnectionReset,
            ibapi::Error::Reconnecting,
            ibapi::Error::Gap(Gap::Lagged { skipped: 1 }),
            ibapi::Error::Timeout,
            ibapi::Error::TwsLinkLost,
            ibapi::Error::UnexpectedEndOfStream,
        ] {
            assert!(is_snapshot_interruption(&error));
        }
    }

    #[test]
    fn fail_snapshot_on_other_errors() {
        for error in [
            ibapi::Error::Shutdown,
            ibapi::Error::UnexpectedWireFormat("foo".into()),
        ] {
            assert!(!is_snapshot_interruption(&error));
        }
    }

    #[test]
    fn skip_interrupted_snapshot() {
        assert!(
            convert_snapshot_result(Err(("open orders", ibapi::Error::Timeout)))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn name_failing_listing_in_snapshot_error() {
        for listing in ["open orders", "completed orders", "executions"] {
            assert_eq!(
                convert_snapshot_result(Err((listing, ibapi::Error::Shutdown))).err(),
                Some(ExternalBrokerClientError::new(format!(
                    "{listing}: client shut down"
                ))),
            );
        }
    }

    #[test]
    fn reject_execution_with_non_positive_quantity() {
        for (shares, quantity) in [(0.0, "0"), (-1.0, "-1")] {
            assert_eq!(
                convert_execution(&IbExecution {
                    shares,
                    ..sample_execution()
                })
                .unwrap_err()
                .to_string(),
                format!("invalid execution quantity: {quantity}"),
            );
        }
    }

    #[test]
    fn reject_execution_with_invalid_time() {
        for time in ["foo", "20261110 20:17:28 Foo/Bar"] {
            assert!(
                convert_execution(&IbExecution {
                    time: time.into(),
                    ..sample_execution()
                })
                .is_err(),
                "{time}",
            );
        }
    }

    #[test]
    fn split_execution_id_with_revision() {
        assert_eq!(
            split_execution_id("0000e1a7.6b0717ad.01.01").unwrap(),
            ("0000e1a7.6b0717ad.01", 1),
        );
        assert_eq!(
            split_execution_id("0000e1a7.6b0717ad.01.02").unwrap(),
            ("0000e1a7.6b0717ad.01", 2),
        );
    }

    #[test]
    fn reject_invalid_execution_id() {
        for id in ["", "foo", ".01", "foo.", "foo.bar", "foo.-1", "foo.1a"] {
            assert_eq!(
                split_execution_id(id).unwrap_err().to_string(),
                format!("invalid execution ID: {id}"),
            );
        }
    }

    #[test]
    fn convert_execution_time_in_utc() {
        assert_eq!(
            convert_execution_time("20261111-02:17:28Z").unwrap(),
            "2026-11-11T02:17:28Z".parse::<Timestamp>().unwrap(),
        );
    }

    #[test]
    fn convert_execution_time_in_time_zone() {
        for time in [
            "20261110 20:17:28 US/Central",
            "20261111 02:17:28 Europe/London",
        ] {
            assert_eq!(
                convert_execution_time(time).unwrap(),
                "2026-11-11T02:17:28Z".parse::<Timestamp>().unwrap(),
                "{time}",
            );
        }
    }

    #[test]
    fn trim_time_zone_of_execution_time() {
        for time in [
            "20261110 20:17:28 US/Central ",
            "20261110 20:17:28  US/Central",
        ] {
            assert_eq!(
                convert_execution_time(time).unwrap(),
                "2026-11-11T02:17:28Z".parse::<Timestamp>().unwrap(),
                "{time}",
            );
        }
    }

    #[test]
    fn reject_execution_time_in_unknown_time_zone() {
        assert!(convert_execution_time("20261110 20:17:28 Foo/Bar").is_err());
    }

    #[test]
    fn reject_invalid_execution_time() {
        for time in ["", "foo", "20261110 20:17:28", "2026-11-11T02:17:28Z"] {
            assert_eq!(
                convert_execution_time(time).unwrap_err().to_string(),
                format!("invalid execution time: {time}"),
            );
        }
    }

    #[test]
    fn build_cache_keys() {
        assert_eq!(
            account_key("live", 30),
            "interactive_brokers:order_update:live:account:30",
        );
        assert_eq!(
            execution_key("live", "exec-30"),
            "interactive_brokers:order_update:live:execution:exec-30",
        );
        assert_eq!(
            execution_account_key("live", "exec-30"),
            "interactive_brokers:order_update:live:execution_account:exec-30",
        );
        assert_eq!(
            execution_order_reference_key("live", "exec-30"),
            "interactive_brokers:order_update:live:execution_order_reference:exec-30",
        );
        assert_eq!(
            order_reference_key("live", 30),
            "interactive_brokers:order_update:live:order_reference:30",
        );
        assert_eq!(
            reject_reason_key("live", 30),
            "interactive_brokers:order_update:live:reject_reason:30",
        );
    }

    #[test]
    fn isolate_state_by_namespace() {
        assert_ne!(account_key("live", 30), account_key("paper", 30));
        assert_ne!(execution_key("live", "foo"), execution_key("paper", "foo"));
        assert_ne!(
            execution_account_key("live", "foo"),
            execution_account_key("paper", "foo"),
        );
        assert_ne!(
            execution_order_reference_key("live", "foo"),
            execution_order_reference_key("paper", "foo"),
        );
        assert_ne!(
            order_reference_key("live", 30),
            order_reference_key("paper", 30),
        );
        assert_ne!(
            reject_reason_key("live", 30),
            reject_reason_key("paper", 30)
        );
    }
}
