use super::{
    DecodeError, EncodeError,
    common::{decode_timestamp, encode_timestamp},
};
use crate::grpc::proto;
use piccat_core::{
    Execution, ExecutionCommission, Money, Order, OrderAnalysis, OrderEvent, OrderEventValue,
    OrderFulfillment, OrderOutcome, OrderSide, OrderStatus, OrderType, OrderValue, TimeInForce,
};
use uuid::Uuid;

impl From<OrderSide> for proto::OrderSide {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => Self::Buy,
            OrderSide::Sell => Self::Sell,
        }
    }
}

impl TryFrom<proto::OrderSide> for OrderSide {
    type Error = DecodeError;

    fn try_from(side: proto::OrderSide) -> Result<Self, Self::Error> {
        Ok(match side {
            proto::OrderSide::Buy => Self::Buy,
            proto::OrderSide::Sell => Self::Sell,
            proto::OrderSide::Unspecified => return Err(DecodeError::UnknownEnum(0)),
        })
    }
}

fn decode_order_side(tag: i32) -> Result<OrderSide, DecodeError> {
    proto::OrderSide::try_from(tag)?.try_into()
}

impl TryFrom<OrderType> for proto::OrderType {
    type Error = EncodeError;

    fn try_from(r#type: OrderType) -> Result<Self, Self::Error> {
        Ok(Self {
            r#type: Some(match r#type {
                OrderType::Market => proto::order_type::Type::Market(proto::MarketOrder {}),
                OrderType::Limit { price } => proto::order_type::Type::Limit(proto::LimitOrder {
                    price: Some(price.try_into()?),
                }),
            }),
        })
    }
}

impl TryFrom<proto::OrderType> for OrderType {
    type Error = DecodeError;

    fn try_from(message: proto::OrderType) -> Result<Self, Self::Error> {
        Ok(
            match message.r#type.ok_or(DecodeError::MissingField("type"))? {
                proto::order_type::Type::Market(_) => Self::Market,
                proto::order_type::Type::Limit(limit) => Self::Limit {
                    price: limit
                        .price
                        .ok_or(DecodeError::MissingField("price"))?
                        .try_into()?,
                },
            },
        )
    }
}

impl From<TimeInForce> for proto::TimeInForce {
    fn from(time_in_force: TimeInForce) -> Self {
        match time_in_force {
            TimeInForce::Day => Self::Day,
            TimeInForce::FillOrKill => Self::FillOrKill,
            TimeInForce::ImmediateOrCancel => Self::ImmediateOrCancel,
        }
    }
}

impl TryFrom<proto::TimeInForce> for TimeInForce {
    type Error = DecodeError;

    fn try_from(time_in_force: proto::TimeInForce) -> Result<Self, Self::Error> {
        Ok(match time_in_force {
            proto::TimeInForce::Day => Self::Day,
            proto::TimeInForce::FillOrKill => Self::FillOrKill,
            proto::TimeInForce::ImmediateOrCancel => Self::ImmediateOrCancel,
            proto::TimeInForce::Unspecified => return Err(DecodeError::UnknownEnum(0)),
        })
    }
}

fn decode_time_in_force(tag: i32) -> Result<TimeInForce, DecodeError> {
    proto::TimeInForce::try_from(tag)?.try_into()
}

impl TryFrom<Order> for proto::Order {
    type Error = EncodeError;

    #[expect(deprecated)]
    fn try_from(order: Order) -> Result<Self, Self::Error> {
        Ok(Self {
            id: Some(order.id().into()),
            contract_id: Some(order.contract_id().into()),
            side: proto::OrderSide::from(order.side()) as i32,
            r#type: Some(order.r#type().try_into()?),
            quantity: Some(order.quantity().try_into()?),
            time_in_force: proto::TimeInForce::from(order.time_in_force()) as i32,
            paper: Default::default(),
            created_at: Some(encode_timestamp(order.created_at())),
        })
    }
}

impl TryFrom<proto::Order> for Order {
    type Error = DecodeError;

    fn try_from(message: proto::Order) -> Result<Self, Self::Error> {
        Ok(Self::new(
            Uuid::try_from(message.id.ok_or(DecodeError::MissingField("id"))?)?,
            message
                .contract_id
                .ok_or(DecodeError::MissingField("contract_id"))?
                .into(),
            decode_order_side(message.side)?,
            message
                .r#type
                .ok_or(DecodeError::MissingField("type"))?
                .try_into()?,
            message
                .quantity
                .ok_or(DecodeError::MissingField("quantity"))?
                .try_into()?,
            decode_time_in_force(message.time_in_force)?,
            decode_timestamp(
                message
                    .created_at
                    .ok_or(DecodeError::MissingField("created_at"))?,
            )?,
        ))
    }
}

impl TryFrom<&OrderValue> for proto::OrderValue {
    type Error = EncodeError;

    fn try_from(value: &OrderValue) -> Result<Self, Self::Error> {
        Ok(Self {
            contract_id: Some(value.contract_id().into()),
            side: proto::OrderSide::from(value.side()) as i32,
            r#type: Some(value.r#type().try_into()?),
            quantity: Some(value.quantity().try_into()?),
            time_in_force: proto::TimeInForce::from(value.time_in_force()) as i32,
        })
    }
}

impl TryFrom<OrderValue> for proto::OrderValue {
    type Error = EncodeError;

    fn try_from(value: OrderValue) -> Result<Self, Self::Error> {
        Self::try_from(&value)
    }
}

impl TryFrom<proto::OrderValue> for OrderValue {
    type Error = DecodeError;

    fn try_from(message: proto::OrderValue) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .contract_id
                .ok_or(DecodeError::MissingField("contract_id"))?
                .into(),
            decode_order_side(message.side)?,
            message
                .r#type
                .ok_or(DecodeError::MissingField("type"))?
                .try_into()?,
            message
                .quantity
                .ok_or(DecodeError::MissingField("quantity"))?
                .try_into()?,
            decode_time_in_force(message.time_in_force)?,
        ))
    }
}

impl TryFrom<OrderAnalysis> for proto::OrderAnalysis {
    type Error = EncodeError;

    fn try_from(analysis: OrderAnalysis) -> Result<Self, Self::Error> {
        Ok(Self {
            commission: Some(
                Money::new(analysis.commission(), analysis.commission_currency()).try_into()?,
            ),
        })
    }
}

impl TryFrom<proto::OrderAnalysis> for OrderAnalysis {
    type Error = DecodeError;

    fn try_from(message: proto::OrderAnalysis) -> Result<Self, Self::Error> {
        let commission = Money::try_from(
            message
                .commission
                .ok_or(DecodeError::MissingField("commission"))?,
        )?;

        Ok(Self::new(commission.amount(), commission.currency()))
    }
}

impl TryFrom<&OrderFulfillment> for proto::OrderFulfillment {
    type Error = EncodeError;

    fn try_from(fulfillment: &OrderFulfillment) -> Result<Self, Self::Error> {
        Ok(Self {
            price: Some(fulfillment.price().try_into()?),
            quantity: Some(fulfillment.quantity().try_into()?),
            commission: Some(
                Money::new(fulfillment.commission(), fulfillment.commission_currency())
                    .try_into()?,
            ),
        })
    }
}

impl TryFrom<proto::OrderFulfillment> for OrderFulfillment {
    type Error = DecodeError;

    fn try_from(message: proto::OrderFulfillment) -> Result<Self, Self::Error> {
        let commission = Money::try_from(
            message
                .commission
                .ok_or(DecodeError::MissingField("commission"))?,
        )?;

        Ok(Self::new(
            message
                .price
                .ok_or(DecodeError::MissingField("price"))?
                .try_into()?,
            message
                .quantity
                .ok_or(DecodeError::MissingField("quantity"))?
                .try_into()?,
            commission.amount(),
            commission.currency(),
        ))
    }
}

impl From<OrderStatus> for proto::OrderStatus {
    fn from(status: OrderStatus) -> Self {
        match status {
            OrderStatus::Pending => Self::Pending,
            OrderStatus::Accepted => Self::Accepted,
            OrderStatus::PartiallyFilled => Self::PartiallyFilled,
            OrderStatus::Filled => Self::Filled,
            OrderStatus::Cancelled => Self::Cancelled,
            OrderStatus::Rejected => Self::Rejected,
        }
    }
}

impl TryFrom<proto::OrderStatus> for OrderStatus {
    type Error = DecodeError;

    fn try_from(status: proto::OrderStatus) -> Result<Self, Self::Error> {
        Ok(match status {
            proto::OrderStatus::Pending => Self::Pending,
            proto::OrderStatus::Accepted => Self::Accepted,
            proto::OrderStatus::PartiallyFilled => Self::PartiallyFilled,
            proto::OrderStatus::Filled => Self::Filled,
            proto::OrderStatus::Cancelled => Self::Cancelled,
            proto::OrderStatus::Rejected => Self::Rejected,
            proto::OrderStatus::Unspecified => return Err(DecodeError::UnknownEnum(0)),
        })
    }
}

fn decode_order_status(tag: i32) -> Result<OrderStatus, DecodeError> {
    proto::OrderStatus::try_from(tag)?.try_into()
}

/// Builds an order-outcome message.
pub fn encode_order_outcome(
    order: Order,
    outcome: OrderOutcome,
) -> Result<proto::OrderOutcome, EncodeError> {
    Ok(proto::OrderOutcome {
        order: Some(order.try_into()?),
        status: proto::OrderStatus::from(outcome.status()) as i32,
        fulfillment: outcome.fulfillment().map(TryInto::try_into).transpose()?,
        reason: outcome.reason().map(Into::into),
    })
}

/// Parses an order-outcome message.
pub fn decode_order_outcome(
    message: proto::OrderOutcome,
) -> Result<(Order, OrderOutcome), DecodeError> {
    Ok((
        Order::try_from(message.order.ok_or(DecodeError::MissingField("order"))?)?,
        OrderOutcome::new(
            decode_order_status(message.status)?,
            message.fulfillment.map(TryInto::try_into).transpose()?,
            message.reason,
        ),
    ))
}

impl TryFrom<&Execution> for proto::Execution {
    type Error = EncodeError;

    fn try_from(execution: &Execution) -> Result<Self, Self::Error> {
        Ok(Self {
            id: execution.id().into(),
            revision: execution.revision(),
            price: Some(execution.price().try_into()?),
            quantity: Some(execution.quantity().try_into()?),
            executed_at: Some(encode_timestamp(execution.executed_at())),
        })
    }
}

impl TryFrom<proto::Execution> for Execution {
    type Error = DecodeError;

    fn try_from(message: proto::Execution) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message.id,
            message.revision,
            message
                .price
                .ok_or(DecodeError::MissingField("price"))?
                .try_into()?,
            message
                .quantity
                .ok_or(DecodeError::MissingField("quantity"))?
                .try_into()?,
            decode_timestamp(
                message
                    .executed_at
                    .ok_or(DecodeError::MissingField("executed_at"))?,
            )?,
        ))
    }
}

impl TryFrom<&ExecutionCommission> for proto::ExecutionCommission {
    type Error = EncodeError;

    fn try_from(commission: &ExecutionCommission) -> Result<Self, Self::Error> {
        Ok(Self {
            execution_id: commission.execution_id().into(),
            revision: commission.revision(),
            commission: Some(commission.commission().try_into()?),
        })
    }
}

impl TryFrom<proto::ExecutionCommission> for ExecutionCommission {
    type Error = DecodeError;

    fn try_from(message: proto::ExecutionCommission) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message.execution_id,
            message.revision,
            message
                .commission
                .ok_or(DecodeError::MissingField("commission"))?
                .try_into()?,
        ))
    }
}

impl TryFrom<&OrderEventValue> for proto::order_event::Value {
    type Error = EncodeError;

    fn try_from(value: &OrderEventValue) -> Result<Self, Self::Error> {
        Ok(match value {
            OrderEventValue::Acceptance => Self::Acceptance(proto::OrderAcceptance {}),
            OrderEventValue::Execution(execution) => Self::Execution(execution.try_into()?),
            OrderEventValue::Commission(commission) => Self::Commission(commission.try_into()?),
            OrderEventValue::Cancellation { reason } => {
                Self::Cancellation(proto::OrderCancellation {
                    reason: reason.clone(),
                })
            }
            OrderEventValue::Rejection { reason } => Self::Rejection(proto::OrderRejection {
                reason: reason.clone(),
            }),
        })
    }
}

impl TryFrom<proto::order_event::Value> for OrderEventValue {
    type Error = DecodeError;

    fn try_from(value: proto::order_event::Value) -> Result<Self, Self::Error> {
        Ok(match value {
            proto::order_event::Value::Acceptance(_) => Self::Acceptance,
            proto::order_event::Value::Execution(execution) => {
                Self::Execution(execution.try_into()?)
            }
            proto::order_event::Value::Commission(commission) => {
                Self::Commission(commission.try_into()?)
            }
            proto::order_event::Value::Cancellation(cancellation) => Self::Cancellation {
                reason: cancellation.reason,
            },
            proto::order_event::Value::Rejection(rejection) => Self::Rejection {
                reason: rejection.reason,
            },
        })
    }
}

impl TryFrom<OrderEvent> for proto::OrderEvent {
    type Error = EncodeError;

    fn try_from(event: OrderEvent) -> Result<Self, Self::Error> {
        Ok(Self {
            sequence: event.sequence(),
            order_id: Some(event.order_id().into()),
            created_at: Some(encode_timestamp(event.created_at())),
            value: Some(event.value().try_into()?),
        })
    }
}

impl TryFrom<proto::OrderEvent> for OrderEvent {
    type Error = DecodeError;

    fn try_from(message: proto::OrderEvent) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message.sequence,
            Uuid::try_from(
                message
                    .order_id
                    .ok_or(DecodeError::MissingField("order_id"))?,
            )?,
            message
                .value
                .ok_or(DecodeError::MissingField("value"))?
                .try_into()?,
            decode_timestamp(
                message
                    .created_at
                    .ok_or(DecodeError::MissingField("created_at"))?,
            )?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{sample_fulfillment, sample_time};
    use piccat_core::{ContractId, Currency};
    use rust_decimal::Decimal;

    mod order_side {
        use super::*;

        #[test]
        fn round_trip_buy() {
            assert_eq!(
                OrderSide::try_from(proto::OrderSide::from(OrderSide::Buy)).unwrap(),
                OrderSide::Buy,
            );
        }

        #[test]
        fn round_trip_sell() {
            assert_eq!(
                OrderSide::try_from(proto::OrderSide::from(OrderSide::Sell)).unwrap(),
                OrderSide::Sell,
            );
        }

        #[test]
        fn reject_unspecified() {
            assert_eq!(
                OrderSide::try_from(proto::OrderSide::Unspecified).unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_order_side(99).unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }
    }

    mod order_type {
        use super::*;

        #[test]
        fn round_trip_market() {
            assert_eq!(
                OrderType::try_from(proto::OrderType::try_from(OrderType::Market).unwrap())
                    .unwrap(),
                OrderType::Market,
            );
        }

        #[test]
        fn round_trip_limit() {
            let r#type = OrderType::Limit {
                price: Decimal::new(15050, 2),
            };

            assert_eq!(
                OrderType::try_from(proto::OrderType::try_from(r#type).unwrap()).unwrap(),
                r#type
            );
        }

        #[test]
        fn reject_missing_kind() {
            assert_eq!(
                OrderType::try_from(proto::OrderType { r#type: None }).unwrap_err(),
                DecodeError::MissingField("type"),
            );
        }
    }

    mod time_in_force {
        use super::*;

        #[test]
        fn round_trip_each_variant() {
            for time_in_force in [
                TimeInForce::Day,
                TimeInForce::FillOrKill,
                TimeInForce::ImmediateOrCancel,
            ] {
                assert_eq!(
                    TimeInForce::try_from(proto::TimeInForce::from(time_in_force)).unwrap(),
                    time_in_force,
                );
            }
        }

        #[test]
        fn reject_unspecified() {
            assert_eq!(
                TimeInForce::try_from(proto::TimeInForce::Unspecified).unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_time_in_force(99).unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }
    }

    mod order {
        use super::*;

        fn sample() -> Order {
            Order::new(
                Uuid::now_v7(),
                ContractId::new(1),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(15000, 2),
                },
                Decimal::new(10, 0),
                TimeInForce::Day,
                sample_time(),
            )
        }

        #[test]
        fn round_trip() {
            let id = Uuid::now_v7();
            let created_at = sample_time();
            let build = || {
                Order::new(
                    id,
                    ContractId::new(1),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(15000, 2),
                    },
                    Decimal::new(10, 0),
                    TimeInForce::Day,
                    created_at,
                )
            };

            assert_eq!(
                Order::try_from(proto::Order::try_from(build()).unwrap()).unwrap(),
                build()
            );
        }

        #[test]
        fn reject_missing_id() {
            let message = proto::Order::try_from(sample()).unwrap();

            assert_eq!(
                Order::try_from(proto::Order {
                    id: None,
                    ..message
                })
                .unwrap_err(),
                DecodeError::MissingField("id"),
            );
        }

        #[test]
        fn reject_missing_quantity() {
            let message = proto::Order::try_from(sample()).unwrap();

            assert_eq!(
                Order::try_from(proto::Order {
                    quantity: None,
                    ..message
                })
                .unwrap_err(),
                DecodeError::MissingField("quantity"),
            );
        }

        #[test]
        fn reject_missing_created_at() {
            let message = proto::Order::try_from(sample()).unwrap();

            assert_eq!(
                Order::try_from(proto::Order {
                    created_at: None,
                    ..message
                })
                .unwrap_err(),
                DecodeError::MissingField("created_at"),
            );
        }
    }

    mod order_value {
        use super::*;

        fn sample() -> OrderValue {
            OrderValue::new(
                ContractId::new(1),
                OrderSide::Sell,
                OrderType::Market,
                Decimal::new(5, 0),
                TimeInForce::FillOrKill,
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                OrderValue::try_from(proto::OrderValue::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn convert_from_reference() {
            assert_eq!(
                proto::OrderValue::try_from(&sample()).unwrap(),
                proto::OrderValue::try_from(sample()).unwrap(),
            );
        }

        #[test]
        fn reject_missing_contract_id() {
            assert_eq!(
                OrderValue::try_from(proto::OrderValue {
                    contract_id: None,
                    side: proto::OrderSide::Buy as i32,
                    r#type: Some(OrderType::Market.try_into().unwrap()),
                    quantity: Some(Decimal::ONE.try_into().unwrap()),
                    time_in_force: proto::TimeInForce::Day as i32,
                })
                .unwrap_err(),
                DecodeError::MissingField("contract_id"),
            );
        }
    }

    mod order_analysis {
        use super::*;

        fn sample() -> OrderAnalysis {
            OrderAnalysis::new(Decimal::new(125, 2), Currency::Usd)
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                OrderAnalysis::try_from(proto::OrderAnalysis::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn reject_missing_commission() {
            assert_eq!(
                OrderAnalysis::try_from(proto::OrderAnalysis { commission: None }).unwrap_err(),
                DecodeError::MissingField("commission"),
            );
        }
    }

    mod order_fulfillment {
        use super::*;

        fn sample() -> OrderFulfillment {
            OrderFulfillment::new(
                Decimal::new(15000, 2),
                Decimal::new(10, 0),
                Decimal::new(125, 2),
                Currency::Usd,
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                OrderFulfillment::try_from(proto::OrderFulfillment::try_from(&sample()).unwrap())
                    .unwrap(),
                sample(),
            );
        }

        #[test]
        fn reject_missing_price() {
            assert_eq!(
                OrderFulfillment::try_from(proto::OrderFulfillment {
                    price: None,
                    quantity: Some(Decimal::ONE.try_into().unwrap()),
                    commission: Some(proto::Money {
                        currency: proto::Currency::Usd as i32,
                        amount: Some(Decimal::ZERO.try_into().unwrap()),
                    }),
                })
                .unwrap_err(),
                DecodeError::MissingField("price"),
            );
        }
    }

    mod order_status {
        use super::*;

        #[test]
        fn round_trip_each_variant() {
            for status in [
                OrderStatus::Pending,
                OrderStatus::Accepted,
                OrderStatus::PartiallyFilled,
                OrderStatus::Filled,
                OrderStatus::Cancelled,
                OrderStatus::Rejected,
            ] {
                assert_eq!(
                    OrderStatus::try_from(proto::OrderStatus::from(status)).unwrap(),
                    status,
                );
            }
        }

        #[test]
        fn reject_unspecified() {
            assert_eq!(
                OrderStatus::try_from(proto::OrderStatus::Unspecified).unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_order_status(99).unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }
    }

    mod order_outcome {
        use super::*;

        fn sample_order() -> Order {
            Order::new(
                Uuid::from_u128(1),
                ContractId::new(1),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(10, 0),
                TimeInForce::Day,
                sample_time(),
            )
        }

        #[test]
        fn round_trip_pending() {
            let outcome = || OrderOutcome::new(OrderStatus::Pending, None, None);

            assert_eq!(
                decode_order_outcome(encode_order_outcome(sample_order(), outcome()).unwrap())
                    .unwrap(),
                (sample_order(), outcome()),
            );
        }

        #[test]
        fn round_trip_filled() {
            let outcome =
                || OrderOutcome::new(OrderStatus::Filled, Some(sample_fulfillment()), None);

            assert_eq!(
                decode_order_outcome(encode_order_outcome(sample_order(), outcome()).unwrap())
                    .unwrap(),
                (sample_order(), outcome()),
            );
        }

        #[test]
        fn round_trip_rejected() {
            let outcome = || OrderOutcome::new(OrderStatus::Rejected, None, Some("foo".into()));

            assert_eq!(
                decode_order_outcome(encode_order_outcome(sample_order(), outcome()).unwrap())
                    .unwrap(),
                (sample_order(), outcome()),
            );
        }

        #[test]
        fn round_trip_cancelled_with_fulfillment() {
            let outcome = || {
                OrderOutcome::new(
                    OrderStatus::Cancelled,
                    Some(sample_fulfillment()),
                    Some("foo".into()),
                )
            };

            assert_eq!(
                decode_order_outcome(encode_order_outcome(sample_order(), outcome()).unwrap())
                    .unwrap(),
                (sample_order(), outcome()),
            );
        }

        #[test]
        fn reject_overflowing_fulfillment() {
            assert!(matches!(
                encode_order_outcome(
                    sample_order(),
                    OrderOutcome::new(
                        OrderStatus::Filled,
                        Some(OrderFulfillment::new(
                            Decimal::MAX,
                            Decimal::MAX,
                            Decimal::ZERO,
                            Currency::Usd,
                        )),
                        None,
                    ),
                )
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_missing_order() {
            assert_eq!(
                decode_order_outcome(proto::OrderOutcome {
                    order: None,
                    status: proto::OrderStatus::Rejected as i32,
                    fulfillment: None,
                    reason: Some("foo".into()),
                })
                .unwrap_err(),
                DecodeError::MissingField("order"),
            );
        }

        #[test]
        fn reject_unspecified_status() {
            assert_eq!(
                decode_order_outcome(proto::OrderOutcome {
                    status: proto::OrderStatus::Unspecified as i32,
                    ..encode_order_outcome(
                        sample_order(),
                        OrderOutcome::new(OrderStatus::Pending, None, None),
                    )
                    .unwrap()
                })
                .unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }
    }

    mod execution {
        use super::*;

        fn sample() -> Execution {
            Execution::new(
                "foo".into(),
                1,
                Decimal::new(15000, 2),
                Decimal::new(10, 0),
                sample_time(),
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                Execution::try_from(proto::Execution::try_from(&sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn reject_overflowing_price() {
            assert!(matches!(
                proto::Execution::try_from(&Execution::new(
                    "foo".into(),
                    0,
                    Decimal::MAX,
                    Decimal::ONE,
                    sample_time(),
                ))
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_missing_price() {
            assert_eq!(
                Execution::try_from(proto::Execution {
                    price: None,
                    ..proto::Execution::try_from(&sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("price"),
            );
        }

        #[test]
        fn reject_missing_quantity() {
            assert_eq!(
                Execution::try_from(proto::Execution {
                    quantity: None,
                    ..proto::Execution::try_from(&sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("quantity"),
            );
        }

        #[test]
        fn reject_missing_executed_at() {
            assert_eq!(
                Execution::try_from(proto::Execution {
                    executed_at: None,
                    ..proto::Execution::try_from(&sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("executed_at"),
            );
        }
    }

    mod execution_commission {
        use super::*;

        fn sample() -> ExecutionCommission {
            ExecutionCommission::new(
                "foo".into(),
                1,
                Money::new(Decimal::new(125, 2), Currency::Usd),
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                ExecutionCommission::try_from(
                    proto::ExecutionCommission::try_from(&sample()).unwrap()
                )
                .unwrap(),
                sample(),
            );
        }

        #[test]
        fn reject_missing_commission() {
            assert_eq!(
                ExecutionCommission::try_from(proto::ExecutionCommission {
                    commission: None,
                    ..proto::ExecutionCommission::try_from(&sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("commission"),
            );
        }
    }

    mod order_event {
        use super::*;

        fn sample(value: OrderEventValue) -> OrderEvent {
            OrderEvent::new(42, Uuid::from_u128(1), value, sample_time())
        }

        fn values() -> [OrderEventValue; 5] {
            [
                OrderEventValue::Acceptance,
                OrderEventValue::Execution(Execution::new(
                    "foo".into(),
                    1,
                    Decimal::new(15000, 2),
                    Decimal::new(10, 0),
                    sample_time(),
                )),
                OrderEventValue::Commission(ExecutionCommission::new(
                    "foo".into(),
                    1,
                    Money::new(Decimal::new(125, 2), Currency::Usd),
                )),
                OrderEventValue::Cancellation {
                    reason: "foo".into(),
                },
                OrderEventValue::Rejection {
                    reason: "foo".into(),
                },
            ]
        }

        #[test]
        fn round_trip_each_value() {
            for value in values() {
                assert_eq!(
                    OrderEvent::try_from(
                        proto::OrderEvent::try_from(sample(value.clone())).unwrap()
                    )
                    .unwrap(),
                    sample(value),
                );
            }
        }

        #[test]
        fn reject_overflowing_commission() {
            assert!(matches!(
                proto::OrderEvent::try_from(sample(OrderEventValue::Commission(
                    ExecutionCommission::new(
                        "foo".into(),
                        0,
                        Money::new(Decimal::MAX, Currency::Usd),
                    )
                )))
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_missing_order_id() {
            assert_eq!(
                OrderEvent::try_from(proto::OrderEvent {
                    order_id: None,
                    ..proto::OrderEvent::try_from(sample(OrderEventValue::Acceptance)).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("order_id"),
            );
        }

        #[test]
        fn reject_missing_value() {
            assert_eq!(
                OrderEvent::try_from(proto::OrderEvent {
                    value: None,
                    ..proto::OrderEvent::try_from(sample(OrderEventValue::Acceptance)).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("value"),
            );
        }

        #[test]
        fn reject_missing_created_at() {
            assert_eq!(
                OrderEvent::try_from(proto::OrderEvent {
                    created_at: None,
                    ..proto::OrderEvent::try_from(sample(OrderEventValue::Acceptance)).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("created_at"),
            );
        }
    }
}
