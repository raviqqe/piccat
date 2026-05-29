use crate::external_broker_client::{
    ExternalBrokerClientError, OrderResultEntry,
    interactive_brokers::{FILLED_ORDER_STATUS, TERMINAL_ORDER_STATUSES},
};
use alloc::sync::Arc;
use core::time::Duration;
use futures::{Stream, stream};
use ibapi::{messages::Notice, orders::OrderUpdate, subscriptions::Subscription};
use mafty::{Cache, Currency, OrderFulfillment};
use rust_decimal::Decimal;
use tracing::{error, info, warn};

const KEY_NAMESPACE: &[&str] = &["interactive_brokers", "order_update"];
const COMMISSION_KEY_KIND: &str = "commission";
const EXECUTION_KEY_KIND: &str = "execution";
const REJECT_REASON_KEY_KIND: &str = "reject_reason";

struct OrderUpdateHandler {
    cache: Arc<dyn Cache + Send + Sync>,
    ttl: Duration,
    account_id: String,
}

impl OrderUpdateHandler {
    const fn new(cache: Arc<dyn Cache + Send + Sync>, ttl: Duration, account_id: String) -> Self {
        Self {
            cache,
            ttl,
            account_id,
        }
    }

    async fn handle(
        &self,
        update: OrderUpdate,
    ) -> Result<Option<OrderResultEntry>, ExternalBrokerClientError> {
        Ok(match update {
            OrderUpdate::OrderStatus(status) => {
                info!(
                    filled = status.filled,
                    order_id = status.order_id,
                    perm_id = status.perm_id,
                    status = status.status,
                    "order update status",
                );

                if TERMINAL_ORDER_STATUSES.contains(&&*status.status) {
                    Some((
                        status.order_id.to_string(),
                        if status.status == FILLED_ORDER_STATUS {
                            Ok(Self::finalize_fulfillment(
                                status.order_id,
                                status.average_fill_price.try_into()?,
                                status.filled.try_into()?,
                                self.commissions(status.order_id).await?,
                            )?)
                        } else {
                            Err(format!(
                                "order cancelled as {}: {}",
                                status.status,
                                self.reject_reason(status.order_id).await?,
                            ))
                        },
                    ))
                } else {
                    None
                }
            }
            OrderUpdate::ExecutionData(data) => {
                info!(
                    execution_id = data.execution.execution_id,
                    order_id = data.execution.order_id,
                    "execution data received"
                );

                self.cache
                    .set(
                        &self.execution_key(&data.execution.execution_id),
                        &data.execution.order_id.to_string(),
                        Some(self.ttl),
                    )
                    .await?;

                None
            }
            OrderUpdate::CommissionReport(report) => {
                info!(
                    commission = report.commission,
                    commission_currency = report.currency,
                    execution_id = report.execution_id,
                    "commission report received"
                );

                if let Some(value) = self
                    .cache
                    .get(&self.execution_key(&report.execution_id))
                    .await?
                {
                    let order_id = value.parse::<i32>()?;

                    self.cache
                        .set(
                            &self.commission_key(order_id),
                            &serde_json::to_string(
                                &self
                                    .commissions(order_id)
                                    .await?
                                    .into_iter()
                                    .chain([(
                                        report.commission.try_into()?,
                                        report.currency.parse()?,
                                    )])
                                    .collect::<Vec<_>>(),
                            )?,
                            Some(self.ttl),
                        )
                        .await?;
                } else {
                    warn!(
                        execution_id = report.execution_id,
                        "commission report without execution data",
                    );
                }

                None
            }
            OrderUpdate::OpenOrder(data) => {
                info!(
                    order_id = data.order_id,
                    perm_id = data.order.perm_id,
                    reject_reason = data.order_state.reject_reason,
                    status = data.order_state.status,
                    warning_text = data.order_state.warning_text,
                    "open order"
                );

                self.cache
                    .set(
                        &self.reject_reason_key(data.order_id),
                        &data.order_state.reject_reason,
                        Some(self.ttl),
                    )
                    .await?;

                None
            }
            OrderUpdate::Message(notice) => {
                Self::log_notice(&notice);

                None
            }
        })
    }

    async fn commissions(
        &self,
        order_id: i32,
    ) -> Result<Vec<(Decimal, Currency)>, ExternalBrokerClientError> {
        Ok(
            if let Some(value) = self.cache.get(&self.commission_key(order_id)).await? {
                serde_json::from_str(&value)?
            } else {
                Default::default()
            },
        )
    }

    async fn reject_reason(&self, order_id: i32) -> Result<String, ExternalBrokerClientError> {
        Ok(self
            .cache
            .get(&self.reject_reason_key(order_id))
            .await?
            .unwrap_or_default())
    }

    fn execution_key(&self, execution_id: &str) -> String {
        key(
            KEY_NAMESPACE,
            &self.account_id,
            EXECUTION_KEY_KIND,
            execution_id,
        )
    }

    fn commission_key(&self, order_id: i32) -> String {
        key(
            KEY_NAMESPACE,
            &self.account_id,
            COMMISSION_KEY_KIND,
            &order_id.to_string(),
        )
    }

    fn reject_reason_key(&self, order_id: i32) -> String {
        key(
            KEY_NAMESPACE,
            &self.account_id,
            REJECT_REASON_KEY_KIND,
            &order_id.to_string(),
        )
    }

    fn finalize_fulfillment(
        order_id: i32,
        price: Decimal,
        quantity: Decimal,
        commissions: Vec<(Decimal, Currency)>,
    ) -> Result<OrderFulfillment, ExternalBrokerClientError> {
        if let Some((_, currency)) = commissions.first()
            && !commissions.iter().all(|(_, other)| other == currency)
        {
            return Err(ExternalBrokerClientError::new(format!(
                "commissions in mixed currencies for order {order_id}",
            )));
        }

        Ok(OrderFulfillment::new(
            price,
            quantity,
            commissions.iter().map(|(price, _)| *price).sum(),
            commissions
                .first()
                .map(|(_, currency)| *currency)
                .unwrap_or_default(),
        ))
    }

    fn log_notice(notice: &Notice) {
        if notice.is_error() {
            error!(
                code = notice.code,
                message = notice.message.as_str(),
                "order update error",
            );
        } else if notice.is_warning() {
            warn!(
                code = notice.code,
                message = notice.message.as_str(),
                "order update warning",
            );
        } else {
            info!(
                code = notice.code,
                message = notice.message.as_str(),
                "order update notice",
            );
        }
    }
}

fn key(namespace: &[&str], account_id: &str, kind: &str, id: &str) -> String {
    [namespace, &[account_id, kind, id]].concat().join(":")
}

pub fn convert_order_updates(
    subscription: Subscription<OrderUpdate>,
    cache: Arc<dyn Cache + Send + Sync>,
    ttl: Duration,
    account_id: String,
) -> impl Stream<Item = Result<OrderResultEntry, ExternalBrokerClientError>> + Send {
    stream::unfold(
        (
            subscription,
            OrderUpdateHandler::new(cache, ttl, account_id),
        ),
        |(mut subscription, handler)| async move {
            Some((
                loop {
                    match subscription.next().await? {
                        Ok(update) => {
                            if let Some(result) = handler.handle(update).await.transpose() {
                                break result;
                            }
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
        CommissionReport, Execution, ExecutionData, Order, OrderData, OrderState, OrderStatus,
    };
    use mafty::MemoryCache;

    const TEST_TTL: Duration = Duration::from_secs(60);
    const TEST_ACCOUNT_ID: &str = "DU0000000";

    fn create_handler() -> OrderUpdateHandler {
        OrderUpdateHandler::new(
            Arc::new(MemoryCache::new()),
            TEST_TTL,
            TEST_ACCOUNT_ID.into(),
        )
    }

    fn execution_update(order_id: i32, execution_id: &str) -> OrderUpdate {
        OrderUpdate::ExecutionData(ExecutionData {
            execution: Execution {
                order_id,
                execution_id: execution_id.into(),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn commission_update(execution_id: &str, commission: f64, currency: &str) -> OrderUpdate {
        OrderUpdate::CommissionReport(CommissionReport {
            execution_id: execution_id.into(),
            commission,
            currency: currency.into(),
            ..Default::default()
        })
    }

    fn status_update(
        order_id: i32,
        status: &str,
        average_fill_price: f64,
        filled: f64,
    ) -> OrderUpdate {
        OrderUpdate::OrderStatus(OrderStatus {
            order_id,
            status: status.into(),
            average_fill_price,
            filled,
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn skip_non_terminal_status() {
        assert!(
            create_handler()
                .handle(status_update(1, "Submitted", 0.0, 0.0))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn emit_filled_result_with_commission() {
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
                .handle(status_update(7, FILLED_ORDER_STATUS, 150.25, 4.0))
                .await
                .unwrap()
                .unwrap(),
            (
                "7".into(),
                Ok(OrderFulfillment::new(
                    Decimal::new(15025, 2),
                    Decimal::new(4, 0),
                    Decimal::new(125, 2),
                    Currency::Usd,
                )),
            ),
        );
    }

    #[tokio::test]
    async fn emit_filled_result_without_commission() {
        assert_eq!(
            create_handler()
                .handle(status_update(8, FILLED_ORDER_STATUS, 100.0, 2.0))
                .await
                .unwrap()
                .unwrap(),
            (
                "8".into(),
                Ok(OrderFulfillment::new(
                    Decimal::new(100, 0),
                    Decimal::new(2, 0),
                    Decimal::ZERO,
                    Currency::default(),
                )),
            ),
        );
    }

    fn open_order_update(order_id: i32, status: &str, reject_reason: &str) -> OrderUpdate {
        OrderUpdate::OpenOrder(OrderData {
            order_id,
            order: Order {
                order_id,
                ..Default::default()
            },
            order_state: OrderState {
                status: status.into(),
                reject_reason: reject_reason.into(),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn emit_failure_for_cancelled_status() {
        let (external_id, fulfillment) = create_handler()
            .handle(status_update(9, "Cancelled", 0.0, 0.0))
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
                "Cancelled",
                "Margin requirement not met",
            ))
            .await
            .unwrap();

        let (_, fulfillment) = handler
            .handle(status_update(16, "Cancelled", 0.0, 0.0))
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
            .handle(open_order_update(18, "Cancelled", "Reason for order 18"))
            .await
            .unwrap();

        let (_, fulfillment) = handler
            .handle(status_update(19, "Cancelled", 0.0, 0.0))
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
            .handle(status_update(10, FILLED_ORDER_STATUS, 100.0, 1.0))
            .await
            .unwrap_err();

        assert!(error.to_string().contains("mixed currencies"));
    }

    #[tokio::test]
    async fn skip_commission_without_execution() {
        let cache = Arc::new(MemoryCache::new());
        let handler = OrderUpdateHandler::new(cache.clone(), TEST_TTL, TEST_ACCOUNT_ID.into());

        assert!(
            handler
                .handle(commission_update("orphan", 1.0, "USD"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .get(&handler.commission_key(0))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn emit_updated_filled_result_on_duplicate_status() {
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
                .handle(status_update(20, FILLED_ORDER_STATUS, 100.0, 1.0))
                .await
                .unwrap()
                .unwrap()
                .1,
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
                .handle(status_update(20, FILLED_ORDER_STATUS, 100.0, 1.0))
                .await
                .unwrap()
                .unwrap()
                .1,
            Ok(OrderFulfillment::new(
                Decimal::new(100, 0),
                Decimal::new(1, 0),
                Decimal::new(15, 1),
                Currency::Usd,
            )),
        );
    }

    #[tokio::test]
    async fn keep_state_after_emission() {
        let cache = Arc::new(MemoryCache::new());
        let handler = OrderUpdateHandler::new(cache.clone(), TEST_TTL, TEST_ACCOUNT_ID.into());

        handler
            .handle(execution_update(23, "exec-keep"))
            .await
            .unwrap();
        handler
            .handle(commission_update("exec-keep", 1.0, "USD"))
            .await
            .unwrap();
        handler
            .handle(status_update(23, FILLED_ORDER_STATUS, 50.0, 1.0))
            .await
            .unwrap();

        assert!(
            cache
                .get(&handler.execution_key("exec-keep"))
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            cache
                .get(&handler.commission_key(23))
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn isolate_state_by_account_id() {
        let cache = Arc::new(MemoryCache::new());
        let first = OrderUpdateHandler::new(cache.clone(), TEST_TTL, "account-a".into());
        let second = OrderUpdateHandler::new(cache.clone(), TEST_TTL, "account-b".into());

        first.handle(execution_update(30, "exec-x")).await.unwrap();
        first
            .handle(open_order_update(30, "Cancelled", "Bad symbol"))
            .await
            .unwrap();

        assert!(
            cache
                .get(&first.execution_key("exec-x"))
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            cache
                .get(&second.execution_key("exec-x"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .get(&first.reject_reason_key(30))
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            cache
                .get(&second.reject_reason_key(30))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn store_reject_reason_in_cache() {
        let cache = Arc::new(MemoryCache::new());
        let handler = OrderUpdateHandler::new(cache.clone(), TEST_TTL, TEST_ACCOUNT_ID.into());

        handler
            .handle(open_order_update(
                40,
                "Cancelled",
                "Margin requirement not met",
            ))
            .await
            .unwrap();

        assert_eq!(
            cache
                .get(&handler.reject_reason_key(40))
                .await
                .unwrap()
                .as_deref(),
            Some("Margin requirement not met"),
        );
    }
}
