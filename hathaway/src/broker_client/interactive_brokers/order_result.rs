use super::FILLED_ORDER_STATUS;
use crate::{
    Currency, OrderFulfillment,
    broker_client::{BrokerClientError, OrderResultEntry},
};
use futures::{Stream, stream};
use ibapi::{messages::Notice, orders::OrderUpdate, subscriptions::Subscription};
use rust_decimal::Decimal;
use std::collections::HashMap;
use tracing::{error, info, warn};

// Note that the "Inactive" state is NOT a terminal state.
// See https://www.interactivebrokers.com/campus/ibkr-api-page/twsapi-doc/#order-status.
const TERMINAL_TERMINAL_ORDER_STATUSES: &[&str] =
    &[FILLED_ORDER_STATUS, "ApiCancelled", "Cancelled"];

#[derive(Default)]
struct OrderUpdateHandler {
    commissions: HashMap<i32, Vec<(Decimal, Currency)>>,
    executions: HashMap<String, i32>,
}

impl OrderUpdateHandler {
    fn handle(
        &mut self,
        update: OrderUpdate,
    ) -> Result<Option<OrderResultEntry>, BrokerClientError> {
        Ok(match update {
            OrderUpdate::OrderStatus(status) => {
                info!(
                    filled = status.filled,
                    order_id = status.order_id,
                    perm_id = status.perm_id,
                    status = status.status,
                    "order update status",
                );

                if TERMINAL_TERMINAL_ORDER_STATUSES.contains(&&*status.status) {
                    // TODO Check removal.
                    self.executions.retain(|_, &mut id| id != status.order_id);

                    Some((
                        status.order_id.to_string(),
                        if status.status == FILLED_ORDER_STATUS {
                            Ok(Self::finalize_fulfillment(
                                status.order_id,
                                status.average_fill_price.try_into()?,
                                status.filled.try_into()?,
                                self.commissions
                                    .remove(&status.order_id)
                                    .unwrap_or_default(),
                            )?)
                        } else {
                            Err(format!("order cancelled: {}", status.status))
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

                self.executions
                    .insert(data.execution.execution_id, data.execution.order_id);

                None
            }
            OrderUpdate::CommissionReport(report) => {
                info!(
                    commission = report.commission,
                    commission_currency = report.currency,
                    execution_id = report.execution_id,
                    "commission report received"
                );

                if let Some(&order_id) = self.executions.get(&report.execution_id) {
                    self.commissions
                        .entry(order_id)
                        .or_default()
                        .push((report.commission.try_into()?, report.currency.parse()?));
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
                    order_id = data.order.order_id,
                    perm_id = data.order.perm_id,
                    status = data.order_state.status,
                    "open order"
                );

                None
            }
            OrderUpdate::Message(notice) => {
                Self::log_notice(&notice);

                None
            }
        })
    }

    fn finalize_fulfillment(
        order_id: i32,
        price: Decimal,
        quantity: Decimal,
        commissions: Vec<(Decimal, Currency)>,
    ) -> Result<OrderFulfillment, BrokerClientError> {
        if let Some((_, currency)) = commissions.first()
            && !commissions.iter().all(|(_, other)| other == currency)
        {
            return Err(BrokerClientError::new(format!(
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

pub fn convert_order_updates(
    subscription: Subscription<OrderUpdate>,
) -> impl Stream<Item = Result<OrderResultEntry, BrokerClientError>> + Send {
    stream::unfold(
        (subscription, OrderUpdateHandler::default()),
        |(mut subscription, mut tracker)| async move {
            Some((
                loop {
                    match subscription.next().await? {
                        Ok(update) => {
                            if let Some(result) = tracker.handle(update).transpose() {
                                break result;
                            }
                        }
                        Err(error) => break Err(error.into()),
                    }
                },
                (subscription, tracker),
            ))
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ibapi::orders::{CommissionReport, Execution, ExecutionData, OrderStatus};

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

    #[test]
    fn skip_non_terminal_status() {
        assert!(
            OrderUpdateHandler::default()
                .handle(status_update(1, "Submitted", 0.0, 0.0))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn emit_filled_result_with_commission() {
        let mut tracker = OrderUpdateHandler::default();

        assert!(
            tracker
                .handle(execution_update(7, "exec-1"))
                .unwrap()
                .is_none()
        );
        assert!(
            tracker
                .handle(commission_update("exec-1", 1.25, "USD"))
                .unwrap()
                .is_none()
        );

        assert_eq!(
            tracker
                .handle(status_update(7, FILLED_ORDER_STATUS, 150.25, 4.0))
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

    #[test]
    fn emit_filled_result_without_commission() {
        assert_eq!(
            OrderUpdateHandler::default()
                .handle(status_update(8, FILLED_ORDER_STATUS, 100.0, 2.0))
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

    #[test]
    fn emit_failure_for_cancelled_status() {
        let (external_id, fulfillment) = OrderUpdateHandler::default()
            .handle(status_update(9, "Cancelled", 0.0, 0.0))
            .unwrap()
            .unwrap();

        assert_eq!(external_id, "9");
        assert!(matches!(fulfillment, Err(message) if message.contains("Cancelled")));
    }

    #[test]
    fn reject_mixed_currency_commissions() {
        let mut tracker = OrderUpdateHandler::default();

        tracker.handle(execution_update(10, "exec-a")).unwrap();
        tracker
            .handle(commission_update("exec-a", 1.0, "USD"))
            .unwrap();
        tracker.handle(execution_update(10, "exec-b")).unwrap();
        tracker
            .handle(commission_update("exec-b", 1.0, "EUR"))
            .unwrap();

        let error = tracker
            .handle(status_update(10, FILLED_ORDER_STATUS, 100.0, 1.0))
            .unwrap_err();

        assert!(error.to_string().contains("mixed currencies"));
    }

    #[test]
    fn release_state_after_emission() {
        let mut tracker = OrderUpdateHandler::default();

        tracker.handle(execution_update(11, "exec-r")).unwrap();
        tracker
            .handle(commission_update("exec-r", 1.0, "USD"))
            .unwrap();
        tracker
            .handle(status_update(11, FILLED_ORDER_STATUS, 50.0, 1.0))
            .unwrap();

        assert!(tracker.commissions.is_empty());
        assert!(tracker.executions.is_empty());
    }

    #[test]
    fn keep_execution_entries_for_other_orders() {
        let mut tracker = OrderUpdateHandler::default();

        tracker.handle(execution_update(12, "exec-x")).unwrap();
        tracker.handle(execution_update(13, "exec-y")).unwrap();
        tracker
            .handle(status_update(12, FILLED_ORDER_STATUS, 100.0, 1.0))
            .unwrap();

        assert_eq!(tracker.executions.get("exec-y"), Some(&13));
        assert!(tracker.executions.get("exec-x").is_none());
    }

    #[test]
    fn skip_commission_without_execution() {
        let mut tracker = OrderUpdateHandler::default();

        assert!(
            tracker
                .handle(commission_update("orphan", 1.0, "USD"))
                .unwrap()
                .is_none()
        );
        assert!(tracker.commissions.is_empty());
    }
}
