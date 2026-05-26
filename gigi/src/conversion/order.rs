use super::{ConversionError, common::decode_currency};
use crate::proto;
use hathaway::{
    Order, OrderAnalysis, OrderFulfillment, OrderSide, OrderType, OrderValue, TimeInForce,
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
    type Error = ConversionError;

    fn try_from(side: proto::OrderSide) -> Result<Self, Self::Error> {
        Ok(match side {
            proto::OrderSide::Buy => Self::Buy,
            proto::OrderSide::Sell => Self::Sell,
            proto::OrderSide::Unspecified => return Err(ConversionError::UnknownEnum(0)),
        })
    }
}

fn decode_order_side(tag: i32) -> Result<OrderSide, ConversionError> {
    proto::OrderSide::try_from(tag)?.try_into()
}

impl TryFrom<OrderType> for proto::OrderType {
    type Error = ConversionError;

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
    type Error = ConversionError;

    fn try_from(message: proto::OrderType) -> Result<Self, Self::Error> {
        Ok(
            match message
                .r#type
                .ok_or(ConversionError::MissingField("order_type.type"))?
            {
                proto::order_type::Type::Market(_) => Self::Market,
                proto::order_type::Type::Limit(limit) => Self::Limit {
                    price: limit
                        .price
                        .ok_or(ConversionError::MissingField("limit_order.price"))?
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
    type Error = ConversionError;

    fn try_from(time_in_force: proto::TimeInForce) -> Result<Self, Self::Error> {
        Ok(match time_in_force {
            proto::TimeInForce::Day => Self::Day,
            proto::TimeInForce::FillOrKill => Self::FillOrKill,
            proto::TimeInForce::ImmediateOrCancel => Self::ImmediateOrCancel,
            proto::TimeInForce::Unspecified => return Err(ConversionError::UnknownEnum(0)),
        })
    }
}

fn decode_time_in_force(tag: i32) -> Result<TimeInForce, ConversionError> {
    proto::TimeInForce::try_from(tag)?.try_into()
}

impl TryFrom<Order> for proto::Order {
    type Error = ConversionError;

    fn try_from(order: Order) -> Result<Self, Self::Error> {
        Ok(Self {
            id: Some(order.id().into()),
            contract_id: Some(order.contract_id().into()),
            side: proto::OrderSide::from(order.side()) as i32,
            r#type: Some(order.r#type().try_into()?),
            quantity: Some(order.quantity().try_into()?),
            time_in_force: proto::TimeInForce::from(order.time_in_force()) as i32,
            paper: order.paper(),
            created_at: Some(order.created_at().try_into()?),
        })
    }
}

impl TryFrom<proto::Order> for Order {
    type Error = ConversionError;

    fn try_from(message: proto::Order) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            Uuid::try_from(
                message
                    .id
                    .ok_or(ConversionError::MissingField("order.id"))?,
            )?,
            message
                .contract_id
                .ok_or(ConversionError::MissingField("order.contract_id"))?
                .into(),
            decode_order_side(message.side)?,
            message
                .r#type
                .ok_or(ConversionError::MissingField("order.type"))?
                .try_into()?,
            message
                .quantity
                .ok_or(ConversionError::MissingField("order.quantity"))?
                .try_into()?,
            decode_time_in_force(message.time_in_force)?,
            message.paper,
            message
                .created_at
                .ok_or(ConversionError::MissingField("order.created_at"))?
                .try_into()?,
        ))
    }
}

impl TryFrom<&OrderValue> for proto::OrderValue {
    type Error = ConversionError;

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
    type Error = ConversionError;

    fn try_from(value: OrderValue) -> Result<Self, Self::Error> {
        Self::try_from(&value)
    }
}

impl TryFrom<proto::OrderValue> for OrderValue {
    type Error = ConversionError;

    fn try_from(message: proto::OrderValue) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .contract_id
                .ok_or(ConversionError::MissingField("order_value.contract_id"))?
                .into(),
            decode_order_side(message.side)?,
            message
                .r#type
                .ok_or(ConversionError::MissingField("order_value.type"))?
                .try_into()?,
            message
                .quantity
                .ok_or(ConversionError::MissingField("order_value.quantity"))?
                .try_into()?,
            decode_time_in_force(message.time_in_force)?,
        ))
    }
}

fn encode_commission(
    amount: rust_decimal::Decimal,
    currency: hathaway::Currency,
) -> Result<proto::Commission, ConversionError> {
    Ok(proto::Commission {
        amount: Some(amount.try_into()?),
        currency: proto::Currency::from(currency) as i32,
    })
}

fn decode_commission(
    message: proto::Commission,
) -> Result<(rust_decimal::Decimal, hathaway::Currency), ConversionError> {
    Ok((
        message
            .amount
            .ok_or(ConversionError::MissingField("commission.amount"))?
            .try_into()?,
        decode_currency(message.currency)?,
    ))
}

impl TryFrom<OrderAnalysis> for proto::OrderAnalysis {
    type Error = ConversionError;

    fn try_from(analysis: OrderAnalysis) -> Result<Self, Self::Error> {
        Ok(Self {
            commission: Some(encode_commission(
                analysis.commission(),
                analysis.commission_currency(),
            )?),
        })
    }
}

impl TryFrom<proto::OrderAnalysis> for OrderAnalysis {
    type Error = ConversionError;

    fn try_from(message: proto::OrderAnalysis) -> Result<Self, Self::Error> {
        let (amount, currency) = decode_commission(
            message
                .commission
                .ok_or(ConversionError::MissingField("order_analysis.commission"))?,
        )?;

        Ok(Self::new(amount, currency))
    }
}

impl TryFrom<OrderFulfillment> for proto::OrderFulfillment {
    type Error = ConversionError;

    fn try_from(fulfillment: OrderFulfillment) -> Result<Self, Self::Error> {
        Ok(Self {
            price: Some(fulfillment.price().try_into()?),
            quantity: Some(fulfillment.quantity().try_into()?),
            commission: Some(encode_commission(
                fulfillment.commission(),
                fulfillment.commission_currency(),
            )?),
        })
    }
}

impl TryFrom<proto::OrderFulfillment> for OrderFulfillment {
    type Error = ConversionError;

    fn try_from(message: proto::OrderFulfillment) -> Result<Self, Self::Error> {
        let (commission, commission_currency) = decode_commission(message.commission.ok_or(
            ConversionError::MissingField("order_fulfillment.commission"),
        )?)?;

        Ok(Self::new(
            message
                .price
                .ok_or(ConversionError::MissingField("order_fulfillment.price"))?
                .try_into()?,
            message
                .quantity
                .ok_or(ConversionError::MissingField("order_fulfillment.quantity"))?
                .try_into()?,
            commission,
            commission_currency,
        ))
    }
}

/// Builds an order-result message.
pub fn encode_order_result(
    order: Order,
    result: Option<Result<OrderFulfillment, String>>,
) -> Result<proto::OrderResult, ConversionError> {
    Ok(proto::OrderResult {
        order: Some(order.try_into()?),
        result: result
            .map(|result| {
                Ok::<_, ConversionError>(match result {
                    Ok(fulfillment) => {
                        proto::order_result::Result::Fulfillment(fulfillment.try_into()?)
                    }
                    Err(message) => proto::order_result::Result::Error(message),
                })
            })
            .transpose()?,
    })
}

/// Parses an order-result message.
pub fn decode_order_result(
    message: proto::OrderResult,
) -> Result<(Order, Option<Result<OrderFulfillment, String>>), ConversionError> {
    Ok((
        Order::try_from(
            message
                .order
                .ok_or(ConversionError::MissingField("order_result.order"))?,
        )?,
        message
            .result
            .map(|result| {
                Ok::<_, ConversionError>(match result {
                    proto::order_result::Result::Fulfillment(fulfillment) => {
                        Ok(fulfillment.try_into()?)
                    }
                    proto::order_result::Result::Error(message) => Err(message),
                })
            })
            .transpose()?,
    ))
}

/// Parses an order-result message that must carry a result.
pub fn decode_completed_order_result(
    message: proto::OrderResult,
) -> Result<(Order, Result<OrderFulfillment, String>), ConversionError> {
    let (order, result) = decode_order_result(message)?;

    Ok((
        order,
        result.ok_or(ConversionError::MissingField("order_result.result"))?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use hathaway::{ContractId, Currency};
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
                ConversionError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_order_side(99).unwrap_err(),
                ConversionError::UnknownEnum(99),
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
                ConversionError::MissingField("order_type.type"),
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
                ConversionError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_time_in_force(99).unwrap_err(),
                ConversionError::UnknownEnum(99),
            );
        }
    }

    mod order {
        use super::*;

        fn sample() -> Order {
            Order::restore(
                Uuid::now_v7(),
                ContractId::new(1),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(15000, 2),
                },
                Decimal::new(10, 0),
                TimeInForce::Day,
                true,
                Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap(),
            )
        }

        #[test]
        fn round_trip() {
            let id = Uuid::now_v7();
            let created_at = Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap();
            let build = || {
                Order::restore(
                    id,
                    ContractId::new(1),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(15000, 2),
                    },
                    Decimal::new(10, 0),
                    TimeInForce::Day,
                    true,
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
                ConversionError::MissingField("order.id"),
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
                ConversionError::MissingField("order.quantity"),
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
                ConversionError::MissingField("order_value.contract_id"),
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
                ConversionError::MissingField("order_analysis.commission"),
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
                OrderFulfillment::try_from(proto::OrderFulfillment::try_from(sample()).unwrap())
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
                    commission: Some(proto::Commission {
                        amount: Some(Decimal::ZERO.try_into().unwrap()),
                        currency: proto::Currency::Usd as i32,
                    }),
                })
                .unwrap_err(),
                ConversionError::MissingField("order_fulfillment.price"),
            );
        }
    }

    mod order_result {
        use super::*;

        fn sample_order() -> Order {
            Order::restore(
                Uuid::from_u128(1),
                ContractId::new(1),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(10, 0),
                TimeInForce::Day,
                true,
                Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap(),
            )
        }

        fn sample_fulfillment() -> OrderFulfillment {
            OrderFulfillment::new(
                Decimal::new(15000, 2),
                Decimal::new(10, 0),
                Decimal::new(125, 2),
                Currency::Usd,
            )
        }

        #[test]
        fn round_trip_fulfillment() {
            assert_eq!(
                decode_order_result(
                    encode_order_result(sample_order(), Some(Ok(sample_fulfillment()))).unwrap(),
                )
                .unwrap(),
                (sample_order(), Some(Ok(sample_fulfillment()))),
            );
        }

        #[test]
        fn round_trip_error() {
            assert_eq!(
                decode_order_result(
                    encode_order_result(sample_order(), Some(Err("rejected".into()))).unwrap(),
                )
                .unwrap(),
                (sample_order(), Some(Err("rejected".into()))),
            );
        }

        #[test]
        fn round_trip_pending() {
            assert_eq!(
                decode_order_result(encode_order_result(sample_order(), None).unwrap()).unwrap(),
                (sample_order(), None),
            );
        }

        #[test]
        fn decode_completed_fulfillment() {
            assert_eq!(
                decode_completed_order_result(
                    encode_order_result(sample_order(), Some(Ok(sample_fulfillment()))).unwrap(),
                )
                .unwrap(),
                (sample_order(), Ok(sample_fulfillment())),
            );
        }

        #[test]
        fn decode_completed_error() {
            assert_eq!(
                decode_completed_order_result(
                    encode_order_result(sample_order(), Some(Err("rejected".into()))).unwrap(),
                )
                .unwrap(),
                (sample_order(), Err("rejected".into())),
            );
        }

        #[test]
        fn reject_missing_order() {
            assert_eq!(
                decode_order_result(proto::OrderResult {
                    order: None,
                    result: Some(proto::order_result::Result::Error("rejected".into())),
                })
                .unwrap_err(),
                ConversionError::MissingField("order_result.order"),
            );
        }

        #[test]
        fn reject_missing_result_when_completed() {
            assert_eq!(
                decode_completed_order_result(encode_order_result(sample_order(), None).unwrap())
                    .unwrap_err(),
                ConversionError::MissingField("order_result.result"),
            );
        }
    }
}
