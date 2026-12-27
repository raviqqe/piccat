use super::{
    DecodeError, EncodeError,
    common::{decode_timestamp, encode_timestamp},
};
use crate::grpc::proto;
use piccat_core::{
    Money, Order, OrderAnalysis, OrderFulfillment, OrderSide, OrderType, OrderValue, TimeInForce,
};
use uuid::{Uuid, Variant, Version};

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

/// Decodes an order ID chosen by a client.
pub fn decode_order_id(message: proto::Uuid) -> Result<Uuid, DecodeError> {
    let id = Uuid::try_from(message)?;

    if id.get_variant() != Variant::RFC4122 || id.get_version() != Some(Version::SortRand) {
        return Err(DecodeError::InvalidUuid(format!(
            "version 7 expected: {id}"
        )));
    }

    Ok(id)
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

impl TryFrom<OrderFulfillment> for proto::OrderFulfillment {
    type Error = EncodeError;

    fn try_from(fulfillment: OrderFulfillment) -> Result<Self, Self::Error> {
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

/// Builds an order-result message.
pub fn encode_order_result(
    order: Order,
    result: Option<Result<OrderFulfillment, String>>,
) -> Result<proto::OrderResult, EncodeError> {
    Ok(proto::OrderResult {
        order: Some(order.try_into()?),
        result: result
            .map(|result| {
                Ok::<_, EncodeError>(match result {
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
) -> Result<(Order, Option<Result<OrderFulfillment, String>>), DecodeError> {
    Ok((
        Order::try_from(message.order.ok_or(DecodeError::MissingField("order"))?)?,
        message
            .result
            .map(|result| {
                Ok::<_, DecodeError>(match result {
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
) -> Result<(Order, Result<OrderFulfillment, String>), DecodeError> {
    let (order, result) = decode_order_result(message)?;

    Ok((order, result.ok_or(DecodeError::MissingField("result"))?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::sample_time;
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

    mod order_id {
        use super::*;

        #[test]
        fn decode() {
            let id = Uuid::now_v7();

            assert_eq!(decode_order_id(id.into()), Ok(id));
        }

        #[test]
        fn reject_invalid_length() {
            assert!(matches!(
                decode_order_id(proto::Uuid { value: vec![0; 15] }),
                Err(DecodeError::InvalidUuid(_)),
            ));
        }

        #[test]
        fn reject_other_version_or_variant() {
            for id in [
                Uuid::nil(),
                Uuid::max(),
                // Version 4
                Uuid::from_u128(0x0123_4567_89ab_4def_8123_4567_89ab_cdef),
                // Version 7 in the Microsoft variant
                Uuid::from_u128(0x0123_4567_89ab_7def_c123_4567_89ab_cdef),
            ] {
                assert_eq!(
                    decode_order_id(id.into()),
                    Err(DecodeError::InvalidUuid(format!(
                        "version 7 expected: {id}"
                    ))),
                );
            }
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

    mod order_result {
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
                DecodeError::MissingField("order"),
            );
        }

        #[test]
        fn reject_missing_result_when_completed() {
            assert_eq!(
                decode_completed_order_result(encode_order_result(sample_order(), None).unwrap())
                    .unwrap_err(),
                DecodeError::MissingField("result"),
            );
        }
    }
}
