//! An order outcome.

use crate::{
    Execution, ExecutionCommission, Order, OrderEvent, OrderEventValue, OrderFulfillment,
    OrderStatus,
};
use alloc::collections::BTreeMap;
use rust_decimal::Decimal;
use serde::Serialize;

// Repeating quotients at full precision overflow 64-bit mantissas of encoded
// decimals.
const PRICE_SCALE: u32 = 8;

/// An order outcome.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct OrderOutcome {
    status: OrderStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    fulfillment: Option<OrderFulfillment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

impl OrderOutcome {
    /// Creates an order outcome.
    pub const fn new(
        status: OrderStatus,
        fulfillment: Option<OrderFulfillment>,
        reason: Option<String>,
    ) -> Self {
        Self {
            status,
            fulfillment,
            reason,
        }
    }

    /// Creates an order outcome from an order and its events.
    pub fn from_events(order: &Order, events: &[OrderEvent]) -> Self {
        let executions = latest_revisions(
            events.iter().filter_map(|event| {
                if let OrderEventValue::Execution(execution) = event.value() {
                    Some(execution)
                } else {
                    None
                }
            }),
            Execution::id,
            Execution::revision,
        );
        let commissions = latest_revisions(
            events.iter().filter_map(|event| {
                if let OrderEventValue::Commission(commission) = event.value() {
                    Some(commission)
                } else {
                    None
                }
            }),
            ExecutionCommission::execution_id,
            ExecutionCommission::revision,
        );
        let quantity = executions
            .values()
            .map(|execution| execution.quantity())
            .fold(Decimal::ZERO, Decimal::saturating_add);
        let cancellation = events.iter().find_map(|event| {
            if let OrderEventValue::Cancellation { reason } = event.value() {
                Some(reason)
            } else {
                None
            }
        });
        let rejection = events.iter().find_map(|event| {
            if let OrderEventValue::Rejection { reason } = event.value() {
                Some(reason)
            } else {
                None
            }
        });
        let fulfillment = if quantity > Decimal::ZERO {
            let turnover = executions
                .values()
                .map(|execution| execution.price().saturating_mul(execution.quantity()))
                .fold(Decimal::ZERO, Decimal::saturating_add);

            Some(OrderFulfillment::new(
                turnover
                    .checked_div(quantity)
                    .unwrap_or(if turnover.is_sign_negative() {
                        Decimal::MIN
                    } else {
                        Decimal::MAX
                    })
                    .round_dp(PRICE_SCALE),
                quantity,
                commissions
                    .values()
                    .map(|commission| commission.commission().amount())
                    .fold(Decimal::ZERO, Decimal::saturating_add),
                commissions
                    .values()
                    .next()
                    .map(|commission| commission.commission().currency())
                    .unwrap_or_default(),
            ))
        } else {
            None
        };

        Self {
            status: if fulfillment.is_some() && quantity >= order.quantity() {
                OrderStatus::Filled
            } else if cancellation.is_some() {
                OrderStatus::Cancelled
            } else if rejection.is_some() {
                OrderStatus::Rejected
            } else if fulfillment.is_some() {
                OrderStatus::PartiallyFilled
            } else if events
                .iter()
                .any(|event| matches!(event.value(), OrderEventValue::Acceptance))
            {
                OrderStatus::Accepted
            } else {
                OrderStatus::Pending
            },
            fulfillment,
            reason: cancellation.or(rejection).cloned(),
        }
    }

    /// Returns a status.
    pub const fn status(&self) -> OrderStatus {
        self.status
    }

    /// Returns a fulfillment.
    pub const fn fulfillment(&self) -> Option<&OrderFulfillment> {
        self.fulfillment.as_ref()
    }

    /// Returns a reason.
    pub fn reason(&self) -> Option<&str> {
        self.reason.as_deref()
    }
}

fn latest_revisions<'a, T>(
    values: impl Iterator<Item = &'a T>,
    id: impl Fn(&'a T) -> &'a str,
    revision: impl Fn(&T) -> u32,
) -> BTreeMap<&'a str, &'a T> {
    values.fold(BTreeMap::new(), |mut values, value| {
        if values
            .get(id(value))
            .is_none_or(|other| revision(other) < revision(value))
        {
            values.insert(id(value), value);
        }

        values
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Currency;

    fn fulfillment(
        price: impl Into<Decimal>,
        quantity: impl Into<Decimal>,
        commission: impl Into<Decimal>,
    ) -> OrderFulfillment {
        OrderFulfillment::new(
            price.into(),
            quantity.into(),
            commission.into(),
            Currency::Usd,
        )
    }

    #[test]
    fn create() {
        let outcome = OrderOutcome::new(
            OrderStatus::Cancelled,
            Some(fulfillment(150, 40, 1)),
            Some("cancelled".into()),
        );

        assert_eq!(outcome.status(), OrderStatus::Cancelled);
        assert_eq!(outcome.fulfillment(), Some(&fulfillment(150, 40, 1)));
        assert_eq!(outcome.reason(), Some("cancelled"));
    }

    #[test]
    fn serialize() {
        assert_eq!(
            serde_json::to_value(OrderOutcome::new(
                OrderStatus::Cancelled,
                Some(fulfillment(150, 40, 1)),
                Some("cancelled".into()),
            ))
            .unwrap(),
            serde_json::json!({
                "status": "cancelled",
                "fulfillment": {
                    "price": "150",
                    "quantity": "40",
                    "commission": "1",
                    "commission_currency": "USD",
                },
                "reason": "cancelled",
            }),
        );
    }

    #[test]
    fn skip_missing_fulfillment_and_reason_in_json() {
        assert_eq!(
            serde_json::to_value(OrderOutcome::new(OrderStatus::Pending, None, None)).unwrap(),
            serde_json::json!({ "status": "pending" }),
        );
    }

    mod from_events {
        use super::*;
        use crate::{ContractId, Money, OrderSide, OrderType, TimeInForce};
        use jiff::Timestamp;
        use uuid::Uuid;

        fn sample_time() -> Timestamp {
            "2026-12-23T14:30:00Z".parse().unwrap()
        }

        fn create_outcome(values: impl IntoIterator<Item = OrderEventValue>) -> OrderOutcome {
            create_outcome_with_quantity(100, values)
        }

        fn create_outcome_with_quantity(
            quantity: impl Into<Decimal>,
            values: impl IntoIterator<Item = OrderEventValue>,
        ) -> OrderOutcome {
            OrderOutcome::from_events(
                &Order::new(
                    Uuid::nil(),
                    ContractId::new(1),
                    OrderSide::Buy,
                    OrderType::Market,
                    quantity.into(),
                    TimeInForce::Day,
                    sample_time(),
                ),
                &values
                    .into_iter()
                    .zip(1..)
                    .map(|(value, sequence)| {
                        OrderEvent::new(sequence, Uuid::nil(), value, sample_time())
                    })
                    .collect::<Vec<_>>(),
            )
        }

        fn execution(
            id: &str,
            revision: u32,
            price: impl Into<Decimal>,
            quantity: impl Into<Decimal>,
        ) -> OrderEventValue {
            OrderEventValue::Execution(Execution::new(
                id.into(),
                revision,
                price.into(),
                quantity.into(),
                sample_time(),
            ))
        }

        fn commission(
            execution_id: &str,
            revision: u32,
            amount: impl Into<Decimal>,
        ) -> OrderEventValue {
            commission_with_currency(execution_id, revision, amount, Currency::Usd)
        }

        fn commission_with_currency(
            execution_id: &str,
            revision: u32,
            amount: impl Into<Decimal>,
            currency: Currency,
        ) -> OrderEventValue {
            OrderEventValue::Commission(ExecutionCommission::new(
                execution_id.into(),
                revision,
                Money::new(amount.into(), currency),
            ))
        }

        fn cancellation(reason: &str) -> OrderEventValue {
            OrderEventValue::Cancellation {
                reason: reason.into(),
            }
        }

        fn rejection(reason: &str) -> OrderEventValue {
            OrderEventValue::Rejection {
                reason: reason.into(),
            }
        }

        #[test]
        fn create_pending() {
            assert_eq!(
                create_outcome([]),
                OrderOutcome::new(OrderStatus::Pending, None, None),
            );
        }

        #[test]
        fn create_pending_with_commission() {
            assert_eq!(
                create_outcome([commission("foo", 0, 1)]),
                OrderOutcome::new(OrderStatus::Pending, None, None),
            );
        }

        #[test]
        fn create_accepted() {
            assert_eq!(
                create_outcome([OrderEventValue::Acceptance]),
                OrderOutcome::new(OrderStatus::Accepted, None, None),
            );
        }

        #[test]
        fn create_partially_filled() {
            assert_eq!(
                create_outcome([OrderEventValue::Acceptance, execution("foo", 0, 150, 40)]),
                OrderOutcome::new(
                    OrderStatus::PartiallyFilled,
                    Some(fulfillment(150, 40, 0)),
                    None,
                ),
            );
        }

        #[test]
        fn create_filled() {
            assert_eq!(
                create_outcome([
                    OrderEventValue::Acceptance,
                    execution("foo", 0, 150, 40),
                    execution("bar", 0, 155, 60),
                    commission("foo", 0, 1),
                    commission("bar", 0, 2),
                ]),
                OrderOutcome::new(OrderStatus::Filled, Some(fulfillment(153, 100, 3)), None),
            );
        }

        #[test]
        fn create_filled_above_order_quantity() {
            assert_eq!(
                create_outcome([execution("foo", 0, 150, 120)]),
                OrderOutcome::new(OrderStatus::Filled, Some(fulfillment(150, 120, 0)), None),
            );
        }

        #[test]
        fn create_cancelled_after_partial_fill() {
            assert_eq!(
                create_outcome([
                    OrderEventValue::Acceptance,
                    execution("foo", 0, 150, 40),
                    commission("foo", 0, 1),
                    cancellation("cancelled"),
                ]),
                OrderOutcome::new(
                    OrderStatus::Cancelled,
                    Some(fulfillment(150, 40, 1)),
                    Some("cancelled".into()),
                ),
            );
        }

        #[test]
        fn create_rejected() {
            assert_eq!(
                create_outcome([rejection("rejected")]),
                OrderOutcome::new(OrderStatus::Rejected, None, Some("rejected".into())),
            );
        }

        #[test]
        fn create_rejected_after_partial_fill() {
            assert_eq!(
                create_outcome([execution("foo", 0, 150, 40), rejection("rejected")]),
                OrderOutcome::new(
                    OrderStatus::Rejected,
                    Some(fulfillment(150, 40, 0)),
                    Some("rejected".into()),
                ),
            );
        }

        #[test]
        fn require_execution_for_fill() {
            assert_eq!(
                create_outcome_with_quantity(0, [rejection("rejected")]),
                OrderOutcome::new(OrderStatus::Rejected, None, Some("rejected".into())),
            );
        }

        #[test]
        fn count_execution_after_cancellation() {
            assert_eq!(
                create_outcome([
                    OrderEventValue::Acceptance,
                    cancellation("cancelled"),
                    execution("foo", 0, 150, 40),
                ]),
                OrderOutcome::new(
                    OrderStatus::Cancelled,
                    Some(fulfillment(150, 40, 0)),
                    Some("cancelled".into()),
                ),
            );
        }

        #[test]
        fn prefer_fill_to_cancellation() {
            assert_eq!(
                create_outcome([execution("foo", 0, 150, 100), cancellation("cancelled")]),
                OrderOutcome::new(
                    OrderStatus::Filled,
                    Some(fulfillment(150, 100, 0)),
                    Some("cancelled".into()),
                ),
            );
        }

        #[test]
        fn prefer_fill_to_rejection() {
            assert_eq!(
                create_outcome([rejection("rejected"), execution("foo", 0, 150, 100)]),
                OrderOutcome::new(
                    OrderStatus::Filled,
                    Some(fulfillment(150, 100, 0)),
                    Some("rejected".into()),
                ),
            );
        }

        #[test]
        fn prefer_cancellation_to_rejection() {
            for values in [
                [cancellation("cancelled"), rejection("rejected")],
                [rejection("rejected"), cancellation("cancelled")],
            ] {
                assert_eq!(
                    create_outcome(values),
                    OrderOutcome::new(OrderStatus::Cancelled, None, Some("cancelled".into())),
                );
            }
        }

        #[test]
        fn prefer_cancellation_to_acceptance() {
            assert_eq!(
                create_outcome([OrderEventValue::Acceptance, cancellation("cancelled")]),
                OrderOutcome::new(OrderStatus::Cancelled, None, Some("cancelled".into())),
            );
        }

        #[test]
        fn prefer_rejection_to_acceptance() {
            assert_eq!(
                create_outcome([OrderEventValue::Acceptance, rejection("rejected")]),
                OrderOutcome::new(OrderStatus::Rejected, None, Some("rejected".into())),
            );
        }

        #[test]
        fn keep_reason_of_first_cancellation() {
            assert_eq!(
                create_outcome([cancellation("foo"), cancellation("bar")]).reason(),
                Some("foo"),
            );
        }

        #[test]
        fn keep_reason_of_first_rejection() {
            assert_eq!(
                create_outcome([rejection("foo"), rejection("bar")]).reason(),
                Some("foo"),
            );
        }

        #[test]
        fn apply_price_correction() {
            assert_eq!(
                create_outcome([
                    OrderEventValue::Acceptance,
                    execution("foo", 0, 150, 100),
                    execution("foo", 1, 151, 100),
                ]),
                OrderOutcome::new(OrderStatus::Filled, Some(fulfillment(151, 100, 0)), None),
            );
        }

        #[test]
        fn apply_quantity_correction() {
            assert_eq!(
                create_outcome([
                    OrderEventValue::Acceptance,
                    execution("foo", 0, 150, 100),
                    execution("foo", 1, 150, 60),
                ]),
                OrderOutcome::new(
                    OrderStatus::PartiallyFilled,
                    Some(fulfillment(150, 60, 0)),
                    None,
                ),
            );
        }

        #[test]
        fn count_duplicate_events_once() {
            assert_eq!(
                create_outcome([
                    OrderEventValue::Acceptance,
                    OrderEventValue::Acceptance,
                    execution("foo", 0, 150, 40),
                    execution("foo", 0, 150, 40),
                    commission("foo", 0, 1),
                    commission("foo", 0, 1),
                ]),
                OrderOutcome::new(
                    OrderStatus::PartiallyFilled,
                    Some(fulfillment(150, 40, 1)),
                    None,
                ),
            );
        }

        #[test]
        fn keep_first_execution_of_revision() {
            assert_eq!(
                create_outcome([execution("foo", 0, 150, 40), execution("foo", 0, 151, 60)])
                    .fulfillment(),
                Some(&fulfillment(150, 40, 0)),
            );
        }

        #[test]
        fn omit_fulfillment_for_zero_executed_quantity() {
            assert_eq!(
                create_outcome([OrderEventValue::Acceptance, execution("foo", 0, 150, 0)]),
                OrderOutcome::new(OrderStatus::Accepted, None, None),
            );
        }

        #[test]
        fn omit_fulfillment_for_negative_executed_quantity() {
            assert_eq!(
                create_outcome([OrderEventValue::Acceptance, execution("foo", 0, 150, -40)]),
                OrderOutcome::new(OrderStatus::Accepted, None, None),
            );
        }

        #[test]
        fn round_average_price() {
            assert_eq!(
                create_outcome([execution("foo", 0, 10, 1), execution("bar", 0, 11, 2)])
                    .fulfillment()
                    .unwrap()
                    .price(),
                Decimal::new(1_066_666_667, 8),
            );
        }

        #[test]
        fn round_average_price_half_to_even() {
            for price in [1, 3] {
                assert_eq!(
                    create_outcome([
                        execution("foo", 0, Decimal::new(price, 8), 1),
                        execution("bar", 0, Decimal::new(2, 8), 1),
                    ])
                    .fulfillment()
                    .unwrap()
                    .price(),
                    Decimal::new(2, 8),
                );
            }
        }

        #[test]
        fn saturate_executed_quantity() {
            let quantity = Decimal::MAX / Decimal::TWO + Decimal::ONE;

            assert_eq!(
                create_outcome([
                    execution("foo", 0, 1, quantity),
                    execution("bar", 0, 1, quantity),
                ]),
                OrderOutcome::new(
                    OrderStatus::Filled,
                    Some(fulfillment(1, Decimal::MAX, 0)),
                    None,
                ),
            );
        }

        #[test]
        fn saturate_execution_turnover() {
            assert_eq!(
                create_outcome([execution("foo", 0, Decimal::MAX, 2)]).fulfillment(),
                Some(&fulfillment(Decimal::MAX / Decimal::TWO, 2, 0)),
            );
        }

        #[test]
        fn saturate_total_turnover() {
            let price = Decimal::MAX / Decimal::TWO + Decimal::ONE;

            assert_eq!(
                create_outcome([execution("foo", 0, price, 1), execution("bar", 0, price, 1)])
                    .fulfillment(),
                Some(&fulfillment(Decimal::MAX / Decimal::TWO, 2, 0)),
            );
        }

        #[test]
        fn saturate_average_price() {
            for price in [Decimal::MAX, Decimal::MIN] {
                assert_eq!(
                    create_outcome([
                        execution("foo", 0, price, 1),
                        // Executed quantities below one overflow the quotient.
                        execution("bar", 0, 0, Decimal::new(-5, 1)),
                    ])
                    .fulfillment(),
                    Some(&fulfillment(price, Decimal::new(5, 1), 0)),
                );
            }
        }

        #[test]
        fn count_commission_without_execution() {
            assert_eq!(
                create_outcome([
                    execution("foo", 0, 150, 40),
                    commission("foo", 0, 1),
                    commission("bar", 0, 2),
                ])
                .fulfillment(),
                Some(&fulfillment(150, 40, 3)),
            );
        }

        #[test]
        fn omit_fulfillment_without_execution() {
            assert_eq!(
                create_outcome([OrderEventValue::Acceptance, commission("foo", 0, 1)]),
                OrderOutcome::new(OrderStatus::Accepted, None, None),
            );
        }

        #[test]
        fn replace_commission_of_corrected_execution() {
            assert_eq!(
                create_outcome([
                    execution("foo", 0, 150, 40),
                    commission("foo", 0, 1),
                    execution("foo", 1, 151, 40),
                    commission("foo", 1, 2),
                ])
                .fulfillment(),
                Some(&fulfillment(151, 40, 2)),
            );
        }

        #[test]
        fn keep_commission_of_corrected_execution() {
            assert_eq!(
                create_outcome([
                    execution("foo", 0, 150, 40),
                    commission("foo", 0, 1),
                    execution("foo", 1, 151, 40),
                ])
                .fulfillment(),
                Some(&fulfillment(151, 40, 1)),
            );
        }

        #[test]
        fn keep_first_commission_of_revision() {
            assert_eq!(
                create_outcome([
                    execution("foo", 0, 150, 40),
                    commission("foo", 0, 1),
                    commission("foo", 0, 2),
                ])
                .fulfillment(),
                Some(&fulfillment(150, 40, 1)),
            );
        }

        #[test]
        fn use_commission_currency() {
            assert_eq!(
                create_outcome([
                    execution("foo", 0, 150, 40),
                    commission_with_currency("foo", 0, 1, Currency::Jpy),
                ])
                .fulfillment(),
                Some(&OrderFulfillment::new(
                    Decimal::new(150, 0),
                    Decimal::new(40, 0),
                    Decimal::new(1, 0),
                    Currency::Jpy,
                )),
            );
        }

        #[test]
        fn use_commission_currency_of_smallest_execution_id() {
            let values = [
                execution("foo", 0, 150, 40),
                commission("foo", 0, 1),
                commission_with_currency("bar", 0, 1, Currency::Jpy),
            ];
            let outcome = create_outcome(values.clone());

            assert_eq!(
                outcome.fulfillment().unwrap().commission_currency(),
                Currency::Jpy,
            );
            assert_eq!(create_outcome(values.into_iter().rev()), outcome);
        }

        #[test]
        fn saturate_commission() {
            assert_eq!(
                create_outcome([
                    execution("foo", 0, 150, 40),
                    commission("foo", 0, Decimal::MAX),
                    commission("bar", 0, 1),
                ])
                .fulfillment(),
                Some(&fulfillment(150, 40, Decimal::MAX)),
            );
        }

        #[test]
        fn ignore_event_order() {
            let values = [
                OrderEventValue::Acceptance,
                execution("foo", 0, 150, 40),
                commission("foo", 0, 1),
                execution("foo", 1, 151, 40),
                commission("foo", 1, 2),
                execution("bar", 0, 155, 20),
                commission("bar", 0, 3),
                cancellation("cancelled"),
                rejection("rejected"),
            ];
            let outcome = create_outcome(values.clone());

            assert_eq!(
                outcome,
                OrderOutcome::new(
                    OrderStatus::Cancelled,
                    Some(fulfillment(Decimal::new(15_233_333_333, 8), 60, 5)),
                    Some("cancelled".into()),
                ),
            );
            assert_eq!(create_outcome(values.into_iter().rev()), outcome);
        }
    }
}
