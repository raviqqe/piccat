use crate::{
    AccountId,
    external_broker_client::{
        ExternalBrokerClientError, OrderOutcomeEntry,
        interactive_brokers::{
            TERMINAL_ORDER_STATUSES, cache_key::cache_key, gap::convert_gap, notice::process_notice,
        },
    },
};
use alloc::{collections::BTreeMap, sync::Arc};
use core::time::Duration;
use futures::{Stream, StreamExt, stream};
use ibapi::{
    notices::Notice,
    orders::{OrderStatusKind, OrderUpdate},
    subscriptions::{Subscription, SubscriptionItem},
};
use piccat_core::{Cache, Currency, OrderFulfillment};
use rust_decimal::Decimal;
use tracing::{error, info, warn};

const KEY_NAMESPACE: &[&str] = &["order_update"];
const ACCOUNT_KEY_KIND: &str = "account";
const COMMISSION_KEY_KIND: &str = "commission";
const EXECUTION_KEY_KIND: &str = "execution";
const FILL_KEY_KIND: &str = "fill";
const REJECT_REASON_KEY_KIND: &str = "reject_reason";

struct OrderUpdateHandler {
    cache: Arc<dyn Cache + Send + Sync>,
    namespace: String,
    ttl: Duration,
    accounts: Arc<BTreeMap<String, AccountId>>,
}

impl OrderUpdateHandler {
    const fn new(
        cache: Arc<dyn Cache + Send + Sync>,
        namespace: String,
        ttl: Duration,
        accounts: Arc<BTreeMap<String, AccountId>>,
    ) -> Self {
        Self {
            cache,
            namespace,
            ttl,
            accounts,
        }
    }

    async fn handle(
        &self,
        update: OrderUpdate,
    ) -> Result<Option<OrderOutcomeEntry>, ExternalBrokerClientError> {
        Ok(match update {
            OrderUpdate::OrderStatus(status) => {
                info!(
                    filled = status.filled,
                    order_id = status.order_id,
                    perm_id = status.perm_id,
                    status = status.status.as_str(),
                    "order update status",
                );

                if status.status == OrderStatusKind::Filled {
                    let price = status
                        .average_fill_price
                        .ok_or_else(|| {
                            ExternalBrokerClientError::new(format!(
                                "filled order {} reported with no average fill price",
                                status.order_id,
                            ))
                        })?
                        .try_into()?;
                    let quantity = status.filled.try_into()?;

                    self.set_fill(status.order_id, price, quantity).await?;

                    Some(
                        self.filled_outcome(status.order_id, price, quantity)
                            .await?,
                    )
                } else if TERMINAL_ORDER_STATUSES.contains(&status.status) {
                    Some(OrderOutcomeEntry {
                        account: self.order_account(status.order_id).await?,
                        external_id: status.order_id.to_string(),
                        outcome: Err(format!(
                            "order cancelled as {}: {}",
                            status.status,
                            self.reject_reason(status.order_id).await?,
                        )),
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

                self.set_order_account(data.execution.order_id, &data.execution.account)
                    .await?;
                self.cache
                    .set(
                        &execution_key(&self.namespace, &data.execution.execution_id),
                        &data.execution.order_id.to_string(),
                        Some(self.ttl),
                    )
                    .await?;

                None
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
                    self.cache
                        .set(
                            &commission_key(&self.namespace, order_id),
                            &serde_json::to_string(
                                &self
                                    .commissions(order_id)
                                    .await?
                                    .into_iter()
                                    .chain([(
                                        report.execution_id,
                                        (
                                            report.commission_and_fees.try_into()?,
                                            report.currency.parse()?,
                                        ),
                                    )])
                                    .collect::<BTreeMap<_, _>>(),
                            )?,
                            Some(self.ttl),
                        )
                        .await?;

                    if let Some((price, quantity)) = self.fill(order_id).await? {
                        Some(self.filled_outcome(order_id, price, quantity).await?)
                    } else {
                        None
                    }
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

                self.set_order_account(data.order.order_id, &data.order.account)
                    .await?;
                self.cache
                    .set(
                        &reject_reason_key(&self.namespace, data.order.order_id),
                        &data.order_state.reject_reason,
                        Some(self.ttl),
                    )
                    .await?;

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

    async fn handle_notice(
        &self,
        notice: &Notice,
    ) -> Result<Option<OrderOutcomeEntry>, ExternalBrokerClientError> {
        let Err(error) = process_notice(notice, "order update") else {
            return Ok(None);
        };
        let Some(order_id) = notice.request_id else {
            return Err(error);
        };

        // Orders rejected on submission are never acknowledged by the broker, and their
        // submitters record the rejections instead.
        Ok(
            if let Some(account) = self.find_order_account(order_id).await? {
                Some(OrderOutcomeEntry {
                    account,
                    external_id: order_id.to_string(),
                    outcome: Err(error.to_string()),
                })
            } else {
                warn!(order_id, %error, "order update error for unknown order");

                None
            },
        )
    }

    async fn order_account(&self, order_id: i32) -> Result<AccountId, ExternalBrokerClientError> {
        self.find_order_account(order_id).await?.ok_or_else(|| {
            ExternalBrokerClientError::new(format!("no known account for order {order_id}"))
        })
    }

    async fn find_order_account(
        &self,
        order_id: i32,
    ) -> Result<Option<AccountId>, ExternalBrokerClientError> {
        Ok(self
            .cache
            .get(&account_key(&self.namespace, order_id))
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

    async fn fill(
        &self,
        order_id: i32,
    ) -> Result<Option<(Decimal, Decimal)>, ExternalBrokerClientError> {
        Ok(self
            .cache
            .get(&fill_key(&self.namespace, order_id))
            .await?
            .map(|value| serde_json::from_str(&value))
            .transpose()?)
    }

    async fn set_fill(
        &self,
        order_id: i32,
        price: Decimal,
        quantity: Decimal,
    ) -> Result<(), ExternalBrokerClientError> {
        self.cache
            .set(
                &fill_key(&self.namespace, order_id),
                &serde_json::to_string(&(price, quantity))?,
                Some(self.ttl),
            )
            .await?;

        Ok(())
    }

    async fn commissions(
        &self,
        order_id: i32,
    ) -> Result<BTreeMap<String, (Decimal, Currency)>, ExternalBrokerClientError> {
        Ok(
            if let Some(value) = self
                .cache
                .get(&commission_key(&self.namespace, order_id))
                .await?
            {
                serde_json::from_str(&value)?
            } else {
                Default::default()
            },
        )
    }

    async fn reject_reason(&self, order_id: i32) -> Result<String, ExternalBrokerClientError> {
        Ok(self
            .cache
            .get(&reject_reason_key(&self.namespace, order_id))
            .await?
            .unwrap_or_default())
    }

    async fn filled_outcome(
        &self,
        order_id: i32,
        price: Decimal,
        quantity: Decimal,
    ) -> Result<OrderOutcomeEntry, ExternalBrokerClientError> {
        Ok(OrderOutcomeEntry {
            account: self.order_account(order_id).await?,
            external_id: order_id.to_string(),
            outcome: Ok(Self::finalize_fulfillment(
                order_id,
                price,
                quantity,
                self.commissions(order_id).await?,
            )?),
        })
    }

    fn finalize_fulfillment(
        order_id: i32,
        price: Decimal,
        quantity: Decimal,
        commissions: BTreeMap<String, (Decimal, Currency)>,
    ) -> Result<OrderFulfillment, ExternalBrokerClientError> {
        if let Some((_, currency)) = commissions.values().next()
            && !commissions.values().all(|(_, other)| other == currency)
        {
            return Err(ExternalBrokerClientError::new(format!(
                "commissions in mixed currencies for order {order_id}",
            )));
        }

        Ok(OrderFulfillment::new(
            price,
            quantity,
            commissions.values().map(|(price, _)| *price).sum(),
            commissions
                .values()
                .next()
                .map(|(_, currency)| *currency)
                .unwrap_or_default(),
        ))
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

fn commission_key(namespace: &str, order_id: i32) -> String {
    key(&[namespace, COMMISSION_KEY_KIND, &order_id.to_string()])
}

fn fill_key(namespace: &str, order_id: i32) -> String {
    key(&[namespace, FILL_KEY_KIND, &order_id.to_string()])
}

fn reject_reason_key(namespace: &str, order_id: i32) -> String {
    key(&[namespace, REJECT_REASON_KEY_KIND, &order_id.to_string()])
}

pub fn convert_order_updates(
    subscription: Subscription<OrderUpdate>,
    cache: Arc<dyn Cache + Send + Sync>,
    namespace: String,
    ttl: Duration,
    accounts: Arc<BTreeMap<String, AccountId>>,
) -> impl Stream<Item = Result<OrderOutcomeEntry, ExternalBrokerClientError>> + Send {
    stream::unfold(
        (
            subscription,
            OrderUpdateHandler::new(cache, namespace, ttl, accounts),
        ),
        |(mut subscription, handler)| async move {
            Some((
                loop {
                    match subscription.next().await? {
                        Ok(SubscriptionItem::Data(update)) => {
                            if let Some(result) = handler.handle(update).await.transpose() {
                                break result;
                            }
                        }
                        Ok(SubscriptionItem::Notice(notice)) => {
                            if let Some(result) = handler.handle_notice(&notice).await.transpose() {
                                break result;
                            }
                        }
                        Ok(SubscriptionItem::Gap(gap)) => {
                            break Err(convert_gap(gap, "order update"));
                        }
                        Err(error) => break Err(error.into()),
                    }
                },
                (subscription, handler),
            ))
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ibapi::orders::{
        CommissionAndFeesReport, Execution, ExecutionData, Order, OrderBound, OrderData,
        OrderState, OrderStatus,
    };
    use piccat_core::MemoryCache;

    const TEST_TTL: Duration = Duration::from_secs(60);
    const TEST_NAMESPACE: &str = "live";
    const TEST_IB_ACCOUNT: &str = "DU0000000";
    const TEST_ACCOUNT: AccountId = AccountId::new(1);

    fn test_accounts() -> Arc<BTreeMap<String, AccountId>> {
        BTreeMap::from([(TEST_IB_ACCOUNT.to_owned(), TEST_ACCOUNT)]).into()
    }

    fn create_handler() -> OrderUpdateHandler {
        OrderUpdateHandler::new(
            Arc::new(MemoryCache::new()),
            TEST_NAMESPACE.to_owned(),
            TEST_TTL,
            test_accounts(),
        )
    }

    fn execution_update(order_id: i32, execution_id: &str) -> OrderUpdate {
        execution_for_account(order_id, execution_id, TEST_IB_ACCOUNT)
    }

    fn execution_for_account(order_id: i32, execution_id: &str, account: &str) -> OrderUpdate {
        OrderUpdate::ExecutionData(ExecutionData {
            execution: Execution {
                order_id,
                execution_id: execution_id.into(),
                account: account.into(),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn commission_update(execution_id: &str, commission: f64, currency: &str) -> OrderUpdate {
        OrderUpdate::CommissionAndFeesReport(CommissionAndFeesReport {
            execution_id: execution_id.into(),
            commission_and_fees: commission,
            currency: currency.into(),
            ..Default::default()
        })
    }

    fn status_update(
        order_id: i32,
        status: OrderStatusKind,
        average_fill_price: f64,
        filled: f64,
    ) -> OrderUpdate {
        OrderUpdate::OrderStatus(OrderStatus {
            order_id,
            status,
            average_fill_price: Some(average_fill_price),
            filled,
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn skip_non_terminal_status() {
        assert!(
            create_handler()
                .handle(status_update(1, OrderStatusKind::Submitted, 0.0, 0.0))
                .await
                .unwrap()
                .is_none()
        );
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
    async fn emit_filled_outcome_with_commission() {
        let handler = create_handler();

        assert!(
            handler
                .handle(execution_update(7, "exec-1"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            handler
                .handle(commission_update("exec-1", 1.25, "USD"))
                .await
                .unwrap()
                .is_none()
        );

        assert_eq!(
            handler
                .handle(status_update(7, OrderStatusKind::Filled, 150.25, 4.0))
                .await
                .unwrap()
                .unwrap(),
            OrderOutcomeEntry {
                account: TEST_ACCOUNT,
                external_id: "7".into(),
                outcome: Ok(OrderFulfillment::new(
                    Decimal::new(15025, 2),
                    Decimal::new(4, 0),
                    Decimal::new(125, 2),
                    Currency::Usd,
                )),
            },
        );
    }

    #[tokio::test]
    async fn emit_filled_outcome_without_commission() {
        let handler = create_handler();

        handler.handle(execution_update(8, "exec-8")).await.unwrap();

        assert_eq!(
            handler
                .handle(status_update(8, OrderStatusKind::Filled, 100.0, 2.0))
                .await
                .unwrap()
                .unwrap(),
            OrderOutcomeEntry {
                account: TEST_ACCOUNT,
                external_id: "8".into(),
                outcome: Ok(OrderFulfillment::new(
                    Decimal::new(100, 0),
                    Decimal::new(2, 0),
                    Decimal::ZERO,
                    Currency::default(),
                )),
            },
        );
    }

    fn open_order_update(
        order_id: i32,
        status: OrderStatusKind,
        reject_reason: &str,
    ) -> OrderUpdate {
        OrderUpdate::OpenOrder(OrderData {
            order: Order {
                order_id,
                account: TEST_IB_ACCOUNT.to_owned(),
                ..Default::default()
            },
            order_state: OrderState {
                status,
                reject_reason: reject_reason.into(),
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

    #[tokio::test]
    async fn emit_failure_for_cancelled_status() {
        let handler = create_handler();

        handler
            .handle(open_order_update(9, OrderStatusKind::Cancelled, ""))
            .await
            .unwrap();

        let OrderOutcomeEntry {
            external_id,
            outcome: fulfillment,
            ..
        } = handler
            .handle(status_update(9, OrderStatusKind::Cancelled, 0.0, 0.0))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(external_id, "9");
        assert!(matches!(fulfillment, Err(message) if message.contains("Cancelled")));
    }

    #[tokio::test]
    async fn emit_failure_with_open_order_reject_reason() {
        let handler = create_handler();

        handler
            .handle(open_order_update(
                16,
                OrderStatusKind::Cancelled,
                "Margin requirement not met",
            ))
            .await
            .unwrap();

        let OrderOutcomeEntry {
            outcome: fulfillment,
            ..
        } = handler
            .handle(status_update(16, OrderStatusKind::Cancelled, 0.0, 0.0))
            .await
            .unwrap()
            .unwrap();

        assert!(matches!(
            fulfillment,
            Err(message) if message.contains("Margin requirement not met"),
        ));
    }

    #[tokio::test]
    async fn isolate_reject_reason_by_order_id() {
        let handler = create_handler();

        handler
            .handle(open_order_update(
                18,
                OrderStatusKind::Cancelled,
                "Reason for order 18",
            ))
            .await
            .unwrap();
        handler
            .handle(open_order_update(19, OrderStatusKind::Cancelled, ""))
            .await
            .unwrap();

        let OrderOutcomeEntry {
            outcome: fulfillment,
            ..
        } = handler
            .handle(status_update(19, OrderStatusKind::Cancelled, 0.0, 0.0))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(fulfillment, Err("order cancelled as Cancelled: ".into()));
    }

    #[tokio::test]
    async fn reject_mixed_currency_commissions() {
        let handler = create_handler();

        handler
            .handle(execution_update(10, "exec-a"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-a", 1.0, "USD"))
            .await
            .unwrap();
        handler
            .handle(execution_update(10, "exec-b"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-b", 1.0, "EUR"))
            .await
            .unwrap();

        let error = handler
            .handle(status_update(10, OrderStatusKind::Filled, 100.0, 1.0))
            .await
            .unwrap_err();

        assert!(error.to_string().contains("mixed currencies"));
    }

    #[tokio::test]
    async fn skip_commission_without_execution() {
        let cache = Arc::new(MemoryCache::new());
        let handler = OrderUpdateHandler::new(
            cache.clone(),
            TEST_NAMESPACE.to_owned(),
            TEST_TTL,
            test_accounts(),
        );

        assert!(
            handler
                .handle(commission_update("orphan", 1.0, "USD"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .get(&commission_key(TEST_NAMESPACE, 0))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn emit_updated_filled_outcome_on_duplicate_status() {
        let handler = create_handler();

        handler
            .handle(execution_update(20, "exec-first"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-first", 1.0, "USD"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(20, OrderStatusKind::Filled, 100.0, 1.0))
                .await
                .unwrap()
                .unwrap()
                .outcome,
            Ok(OrderFulfillment::new(
                Decimal::new(100, 0),
                Decimal::new(1, 0),
                Decimal::new(1, 0),
                Currency::Usd,
            )),
        );

        handler
            .handle(execution_update(20, "exec-second"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-second", 0.5, "USD"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(20, OrderStatusKind::Filled, 100.0, 1.0))
                .await
                .unwrap()
                .unwrap()
                .outcome,
            Ok(OrderFulfillment::new(
                Decimal::new(100, 0),
                Decimal::new(1, 0),
                Decimal::new(15, 1),
                Currency::Usd,
            )),
        );
    }

    #[tokio::test]
    async fn emit_updated_outcome_for_late_commissions() {
        let handler = create_handler();

        handler
            .handle(execution_update(25, "exec-late"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(25, OrderStatusKind::Filled, 100.0, 1.0))
                .await
                .unwrap()
                .unwrap()
                .outcome,
            Ok(OrderFulfillment::new(
                Decimal::new(100, 0),
                Decimal::new(1, 0),
                Decimal::ZERO,
                Currency::default(),
            )),
        );

        assert_eq!(
            handler
                .handle(commission_update("exec-late", 1.25, "USD"))
                .await
                .unwrap()
                .unwrap(),
            OrderOutcomeEntry {
                account: TEST_ACCOUNT,
                external_id: "25".into(),
                outcome: Ok(OrderFulfillment::new(
                    Decimal::new(100, 0),
                    Decimal::new(1, 0),
                    Decimal::new(125, 2),
                    Currency::Usd,
                )),
            },
        );

        handler
            .handle(execution_update(25, "exec-late-2"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(commission_update("exec-late-2", 0.75, "USD"))
                .await
                .unwrap()
                .unwrap()
                .outcome,
            Ok(OrderFulfillment::new(
                Decimal::new(100, 0),
                Decimal::new(1, 0),
                Decimal::new(200, 2),
                Currency::Usd,
            )),
        );
    }

    #[tokio::test]
    async fn skip_commission_before_terminal_status() {
        let handler = create_handler();

        handler
            .handle(execution_update(26, "exec-early"))
            .await
            .unwrap();

        assert!(
            handler
                .handle(commission_update("exec-early", 1.0, "USD"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn skip_commission_after_cancelled_status() {
        let handler = create_handler();

        handler
            .handle(execution_update(27, "exec-cancelled"))
            .await
            .unwrap();
        handler
            .handle(status_update(27, OrderStatusKind::Cancelled, 0.0, 0.0))
            .await
            .unwrap();

        assert!(
            handler
                .handle(commission_update("exec-cancelled", 1.0, "USD"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn dedupe_redelivered_commission_report() {
        let handler = create_handler();

        handler
            .handle(execution_update(11, "exec-dup"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-dup", 1.25, "USD"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-dup", 1.25, "USD"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(11, OrderStatusKind::Filled, 100.0, 1.0))
                .await
                .unwrap()
                .unwrap()
                .outcome,
            Ok(OrderFulfillment::new(
                Decimal::new(100, 0),
                Decimal::new(1, 0),
                Decimal::new(125, 2),
                Currency::Usd,
            )),
        );
    }

    #[tokio::test]
    async fn keep_state_after_emission() {
        let cache = Arc::new(MemoryCache::new());
        let handler = OrderUpdateHandler::new(
            cache.clone(),
            TEST_NAMESPACE.to_owned(),
            TEST_TTL,
            test_accounts(),
        );

        handler
            .handle(execution_update(23, "exec-keep"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-keep", 1.0, "USD"))
            .await
            .unwrap();
        handler
            .handle(status_update(23, OrderStatusKind::Filled, 50.0, 1.0))
            .await
            .unwrap();

        assert!(
            cache
                .get(&execution_key(TEST_NAMESPACE, "exec-keep"))
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            cache
                .get(&commission_key(TEST_NAMESPACE, 23))
                .await
                .unwrap()
                .is_some()
        );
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
            commission_key("live", 30),
            "interactive_brokers:order_update:live:commission:30",
        );
        assert_eq!(
            fill_key("live", 30),
            "interactive_brokers:order_update:live:fill:30",
        );
        assert_eq!(
            reject_reason_key("live", 30),
            "interactive_brokers:order_update:live:reject_reason:30",
        );
    }

    #[test]
    fn isolate_state_by_namespace() {
        assert_ne!(commission_key("live", 30), commission_key("paper", 30));
        assert_ne!(
            reject_reason_key("live", 30),
            reject_reason_key("paper", 30)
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
        );

        handler
            .handle(open_order_update(
                40,
                OrderStatusKind::Cancelled,
                "Margin requirement not met",
            ))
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
    async fn tag_terminal_outcome_with_per_order_account() {
        let account_a = AccountId::new(10);
        let account_b = AccountId::new(20);
        let handler = OrderUpdateHandler::new(
            Arc::new(MemoryCache::new()),
            TEST_NAMESPACE.to_owned(),
            TEST_TTL,
            BTreeMap::from([
                ("DU111".to_owned(), account_a),
                ("DU222".to_owned(), account_b),
            ])
            .into(),
        );

        handler
            .handle(execution_for_account(5, "exec-5", "DU222"))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle(status_update(5, OrderStatusKind::Filled, 100.0, 1.0))
                .await
                .unwrap()
                .unwrap()
                .account,
            account_b,
        );
    }

    #[tokio::test]
    async fn fail_terminal_outcome_without_known_account() {
        assert!(
            create_handler()
                .handle(status_update(9, OrderStatusKind::Filled, 100.0, 1.0))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn fail_terminal_outcome_for_unmanaged_account() {
        let handler = create_handler();

        handler
            .handle(execution_for_account(5, "exec-5", "DU999999"))
            .await
            .unwrap();

        assert!(
            handler
                .handle(status_update(5, OrderStatusKind::Filled, 100.0, 1.0))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn fail_filled_outcome_without_average_fill_price() {
        let handler = create_handler();

        handler
            .handle(execution_update(12, "exec-12"))
            .await
            .unwrap();

        let error = handler
            .handle(OrderUpdate::OrderStatus(OrderStatus {
                order_id: 12,
                status: OrderStatusKind::Filled,
                average_fill_price: None,
                filled: 1.0,
                ..Default::default()
            }))
            .await
            .unwrap_err();

        assert!(error.to_string().contains("average fill price"));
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
    async fn emit_failure_for_order_error() {
        let handler = create_handler();

        handler
            .handle(open_order_update(50, OrderStatusKind::Submitted, ""))
            .await
            .unwrap();

        assert_eq!(
            handler
                .handle_notice(&notice(Some(50), 201, "Order rejected - reason:foo"))
                .await
                .unwrap(),
            Some(OrderOutcomeEntry {
                account: TEST_ACCOUNT,
                external_id: "50".into(),
                outcome: Err("order update error 201: Order rejected - reason:foo".into()),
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
            .handle(execution_for_account(52, "exec-52", "DU999999"))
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
}
