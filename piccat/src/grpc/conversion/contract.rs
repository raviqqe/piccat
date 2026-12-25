use super::{DecodeError, EncodeError, common::decode_currency};
use crate::grpc::proto;
use piccat_core::{Contract, OptionRight, PriceIncrement, SecurityType};
use rust_decimal::Decimal;

impl From<OptionRight> for proto::OptionRight {
    fn from(right: OptionRight) -> Self {
        match right {
            OptionRight::Call => Self::Call,
            OptionRight::Put => Self::Put,
        }
    }
}

impl TryFrom<proto::OptionRight> for OptionRight {
    type Error = DecodeError;

    fn try_from(right: proto::OptionRight) -> Result<Self, Self::Error> {
        Ok(match right {
            proto::OptionRight::Call => Self::Call,
            proto::OptionRight::Put => Self::Put,
            proto::OptionRight::Unspecified => return Err(DecodeError::UnknownEnum(0)),
        })
    }
}

fn decode_option_right(tag: i32) -> Result<OptionRight, DecodeError> {
    proto::OptionRight::try_from(tag)?.try_into()
}

impl TryFrom<SecurityType> for proto::contract::SecurityType {
    type Error = EncodeError;

    fn try_from(security_type: SecurityType) -> Result<Self, Self::Error> {
        Ok(match security_type {
            SecurityType::Future {
                last_trading_day,
                multiplier,
                trading_class,
            } => Self::Future(proto::FutureContract {
                last_trading_day: Some(last_trading_day.into()),
                multiplier: Some(multiplier.try_into()?),
                trading_class,
            }),
            SecurityType::Option {
                last_trading_day,
                strike,
                right,
                multiplier,
                trading_class,
            } => Self::Option(proto::OptionContract {
                last_trading_day: Some(last_trading_day.into()),
                strike: Some(strike.try_into()?),
                right: proto::OptionRight::from(right) as i32,
                multiplier: Some(multiplier.try_into()?),
                trading_class,
            }),
            SecurityType::Stock => Self::Stock(proto::StockContract {}),
        })
    }
}

impl TryFrom<proto::contract::SecurityType> for SecurityType {
    type Error = DecodeError;

    fn try_from(security_type: proto::contract::SecurityType) -> Result<Self, Self::Error> {
        Ok(match security_type {
            proto::contract::SecurityType::Future(message) => Self::Future {
                last_trading_day: message
                    .last_trading_day
                    .ok_or(DecodeError::MissingField("last_trading_day"))?
                    .try_into()?,
                multiplier: decode_positive_decimal(message.multiplier, "multiplier")?,
                trading_class: decode_trading_class(message.trading_class)?,
            },
            proto::contract::SecurityType::Option(message) => Self::Option {
                last_trading_day: message
                    .last_trading_day
                    .ok_or(DecodeError::MissingField("last_trading_day"))?
                    .try_into()?,
                strike: decode_positive_decimal(message.strike, "strike")?,
                right: decode_option_right(message.right)?,
                multiplier: decode_positive_decimal(message.multiplier, "multiplier")?,
                trading_class: decode_trading_class(message.trading_class)?,
            },
            proto::contract::SecurityType::Stock(proto::StockContract {}) => Self::Stock,
        })
    }
}

fn decode_positive_decimal(
    message: Option<proto::Decimal>,
    field: &'static str,
) -> Result<Decimal, DecodeError> {
    let value = Decimal::try_from(message.ok_or(DecodeError::MissingField(field))?)?;

    if value > Decimal::ZERO {
        Ok(value)
    } else {
        Err(DecodeError::InvalidDecimal(format!(
            "{field} not positive: {value}"
        )))
    }
}

fn decode_trading_class(trading_class: String) -> Result<String, DecodeError> {
    if trading_class.is_empty() {
        Err(DecodeError::MissingField("trading_class"))
    } else {
        Ok(trading_class)
    }
}

impl TryFrom<PriceIncrement> for proto::PriceIncrement {
    type Error = EncodeError;

    fn try_from(increment: PriceIncrement) -> Result<Self, Self::Error> {
        Ok(Self {
            lower_bound: Some(increment.lower_bound().try_into()?),
            increment: Some(increment.increment().try_into()?),
        })
    }
}

impl TryFrom<proto::PriceIncrement> for PriceIncrement {
    type Error = DecodeError;

    fn try_from(message: proto::PriceIncrement) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .lower_bound
                .ok_or(DecodeError::MissingField("lower_bound"))?
                .try_into()?,
            message
                .increment
                .ok_or(DecodeError::MissingField("increment"))?
                .try_into()?,
        ))
    }
}

impl TryFrom<Contract> for proto::Contract {
    type Error = EncodeError;

    fn try_from(contract: Contract) -> Result<Self, Self::Error> {
        Ok(Self {
            id: Some(contract.id().into()),
            symbol: contract.symbol().into(),
            currency: proto::Currency::from(contract.currency()) as i32,
            exchange: contract.exchange().into(),
            security_type: Some(contract.security_type().clone().try_into()?),
            price_increments: contract
                .price_increments()
                .iter()
                .copied()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            lot_size: contract.lot_size().map(TryInto::try_into).transpose()?,
        })
    }
}

impl TryFrom<proto::Contract> for Contract {
    type Error = DecodeError;

    fn try_from(message: proto::Contract) -> Result<Self, Self::Error> {
        if message.price_increments.is_empty() {
            return Err(DecodeError::MissingField("price_increments"));
        }

        Ok(Self::new(
            message.id.ok_or(DecodeError::MissingField("id"))?.into(),
            message.symbol,
            decode_currency(message.currency)?,
            message.exchange,
            message
                .security_type
                .ok_or(DecodeError::MissingField("security_type"))?
                .try_into()?,
            message
                .price_increments
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            message.lot_size.map(TryInto::try_into).transpose()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;
    use piccat_core::{ContractId, Currency};

    fn sample_future() -> SecurityType {
        SecurityType::Future {
            last_trading_day: date(2026, 12, 18),
            multiplier: Decimal::new(1, 1),
            trading_class: "MBT".into(),
        }
    }

    fn sample_option() -> SecurityType {
        SecurityType::Option {
            last_trading_day: date(2026, 12, 17),
            strike: Decimal::new(60_005, 1),
            right: OptionRight::Put,
            multiplier: Decimal::new(100, 0),
            trading_class: "SPX".into(),
        }
    }

    mod option_right {
        use super::*;

        #[test]
        fn round_trip_each_variant() {
            for right in [OptionRight::Call, OptionRight::Put] {
                assert_eq!(
                    OptionRight::try_from(proto::OptionRight::from(right)).unwrap(),
                    right,
                );
            }
        }

        #[test]
        fn reject_unspecified() {
            assert_eq!(
                OptionRight::try_from(proto::OptionRight::Unspecified).unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_option_right(99).unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }
    }

    mod security_type {
        use super::*;

        fn future_message() -> proto::FutureContract {
            proto::FutureContract {
                last_trading_day: Some(date(2026, 12, 18).into()),
                multiplier: Some(Decimal::new(1, 1).try_into().unwrap()),
                trading_class: "MBT".into(),
            }
        }

        fn option_message() -> proto::OptionContract {
            proto::OptionContract {
                last_trading_day: Some(date(2026, 12, 17).into()),
                strike: Some(Decimal::new(60_005, 1).try_into().unwrap()),
                right: proto::OptionRight::Put as i32,
                multiplier: Some(Decimal::new(100, 0).try_into().unwrap()),
                trading_class: "SPX".into(),
            }
        }

        #[test]
        fn round_trip_each_variant() {
            for security_type in [sample_future(), sample_option(), SecurityType::Stock] {
                assert_eq!(
                    SecurityType::try_from(
                        proto::contract::SecurityType::try_from(security_type.clone()).unwrap(),
                    )
                    .unwrap(),
                    security_type,
                );
            }
        }

        #[test]
        fn encode_future() {
            assert_eq!(
                proto::contract::SecurityType::try_from(sample_future()).unwrap(),
                proto::contract::SecurityType::Future(future_message()),
            );
        }

        #[test]
        fn encode_option() {
            assert_eq!(
                proto::contract::SecurityType::try_from(sample_option()).unwrap(),
                proto::contract::SecurityType::Option(option_message()),
            );
        }

        #[test]
        fn reject_missing_future_last_trading_day() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Future(
                    proto::FutureContract {
                        last_trading_day: None,
                        ..future_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::MissingField("last_trading_day"),
            );
        }

        #[test]
        fn reject_missing_future_multiplier() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Future(
                    proto::FutureContract {
                        multiplier: None,
                        ..future_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::MissingField("multiplier"),
            );
        }

        #[test]
        fn reject_missing_future_trading_class() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Future(
                    proto::FutureContract {
                        trading_class: String::new(),
                        ..future_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::MissingField("trading_class"),
            );
        }

        #[test]
        fn reject_missing_option_last_trading_day() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Option(
                    proto::OptionContract {
                        last_trading_day: None,
                        ..option_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::MissingField("last_trading_day"),
            );
        }

        #[test]
        fn reject_missing_strike() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Option(
                    proto::OptionContract {
                        strike: None,
                        ..option_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::MissingField("strike"),
            );
        }

        #[test]
        fn reject_missing_option_multiplier() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Option(
                    proto::OptionContract {
                        multiplier: None,
                        ..option_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::MissingField("multiplier"),
            );
        }

        #[test]
        fn reject_missing_option_trading_class() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Option(
                    proto::OptionContract {
                        trading_class: String::new(),
                        ..option_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::MissingField("trading_class"),
            );
        }

        #[test]
        fn reject_unspecified_right() {
            assert_eq!(
                SecurityType::try_from(proto::contract::SecurityType::Option(
                    proto::OptionContract {
                        right: proto::OptionRight::Unspecified as i32,
                        ..option_message()
                    },
                ))
                .unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn reject_non_positive_future_multiplier() {
            for value in [Decimal::ZERO, Decimal::NEGATIVE_ONE] {
                assert_eq!(
                    SecurityType::try_from(proto::contract::SecurityType::Future(
                        proto::FutureContract {
                            multiplier: Some(value.try_into().unwrap()),
                            ..future_message()
                        },
                    ))
                    .unwrap_err(),
                    DecodeError::InvalidDecimal(format!("multiplier not positive: {value}")),
                );
            }
        }

        #[test]
        fn reject_non_positive_strike() {
            for value in [Decimal::ZERO, Decimal::NEGATIVE_ONE] {
                assert_eq!(
                    SecurityType::try_from(proto::contract::SecurityType::Option(
                        proto::OptionContract {
                            strike: Some(value.try_into().unwrap()),
                            ..option_message()
                        },
                    ))
                    .unwrap_err(),
                    DecodeError::InvalidDecimal(format!("strike not positive: {value}")),
                );
            }
        }

        #[test]
        fn reject_non_positive_option_multiplier() {
            for value in [Decimal::ZERO, Decimal::NEGATIVE_ONE] {
                assert_eq!(
                    SecurityType::try_from(proto::contract::SecurityType::Option(
                        proto::OptionContract {
                            multiplier: Some(value.try_into().unwrap()),
                            ..option_message()
                        },
                    ))
                    .unwrap_err(),
                    DecodeError::InvalidDecimal(format!("multiplier not positive: {value}")),
                );
            }
        }

        #[test]
        fn reject_overflowing_strike() {
            assert!(matches!(
                proto::contract::SecurityType::try_from(SecurityType::Option {
                    last_trading_day: date(2026, 12, 17),
                    strike: Decimal::MAX,
                    right: OptionRight::Call,
                    multiplier: Decimal::new(100, 0),
                    trading_class: "SPX".into(),
                })
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }
    }

    mod price_increment {
        use super::*;

        fn sample() -> PriceIncrement {
            PriceIncrement::new(Decimal::new(1_000, 0), Decimal::new(5, 1))
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                PriceIncrement::try_from(proto::PriceIncrement::try_from(sample()).unwrap())
                    .unwrap(),
                sample(),
            );
        }

        #[test]
        fn reject_missing_lower_bound() {
            assert_eq!(
                PriceIncrement::try_from(proto::PriceIncrement {
                    lower_bound: None,
                    increment: Some(Decimal::ONE.try_into().unwrap()),
                })
                .unwrap_err(),
                DecodeError::MissingField("lower_bound"),
            );
        }

        #[test]
        fn reject_missing_increment() {
            assert_eq!(
                PriceIncrement::try_from(proto::PriceIncrement {
                    lower_bound: Some(Decimal::ZERO.try_into().unwrap()),
                    increment: None,
                })
                .unwrap_err(),
                DecodeError::MissingField("increment"),
            );
        }
    }

    mod contract {
        use super::*;

        fn create_contract(
            security_type: SecurityType,
            price_increments: Vec<PriceIncrement>,
            lot_size: Option<Decimal>,
        ) -> Contract {
            Contract::new(
                ContractId::new(42),
                "7203".into(),
                Currency::Jpy,
                "TSEJ".into(),
                security_type,
                price_increments,
                lot_size,
            )
        }

        fn sample() -> Contract {
            create_contract(
                SecurityType::Stock,
                vec![
                    PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 1)),
                    PriceIncrement::new(Decimal::new(10_000, 0), Decimal::new(5, 1)),
                ],
                Some(Decimal::new(100, 0)),
            )
        }

        fn sample_message() -> proto::Contract {
            sample().try_into().unwrap()
        }

        #[test]
        fn round_trip() {
            assert_eq!(Contract::try_from(sample_message()).unwrap(), sample());
        }

        #[test]
        fn round_trip_derivatives() {
            for security_type in [sample_future(), sample_option()] {
                let contract = create_contract(
                    security_type,
                    vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(25, 2))],
                    None,
                );

                assert_eq!(
                    Contract::try_from(proto::Contract::try_from(contract.clone()).unwrap())
                        .unwrap(),
                    contract,
                );
            }
        }

        #[test]
        fn round_trip_without_lot_size() {
            let contract = create_contract(
                SecurityType::Stock,
                vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 2))],
                None,
            );

            assert_eq!(
                Contract::try_from(proto::Contract::try_from(contract.clone()).unwrap()).unwrap(),
                contract,
            );
        }

        #[test]
        fn reject_missing_id() {
            assert_eq!(
                Contract::try_from(proto::Contract {
                    id: None,
                    ..sample_message()
                })
                .unwrap_err(),
                DecodeError::MissingField("id"),
            );
        }

        #[test]
        fn reject_unknown_currency() {
            assert_eq!(
                Contract::try_from(proto::Contract {
                    currency: 99,
                    ..sample_message()
                })
                .unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }

        #[test]
        fn reject_missing_security_type() {
            assert_eq!(
                Contract::try_from(proto::Contract {
                    security_type: None,
                    ..sample_message()
                })
                .unwrap_err(),
                DecodeError::MissingField("security_type"),
            );
        }

        #[test]
        fn reject_missing_price_increments() {
            assert_eq!(
                Contract::try_from(proto::Contract {
                    price_increments: vec![],
                    ..sample_message()
                })
                .unwrap_err(),
                DecodeError::MissingField("price_increments"),
            );
        }

        #[test]
        fn reject_price_increment_without_increment() {
            assert_eq!(
                Contract::try_from(proto::Contract {
                    price_increments: vec![proto::PriceIncrement {
                        lower_bound: Some(Decimal::ZERO.try_into().unwrap()),
                        increment: None,
                    }],
                    ..sample_message()
                })
                .unwrap_err(),
                DecodeError::MissingField("increment"),
            );
        }

        #[test]
        fn reject_overflowing_price_increment() {
            assert!(matches!(
                proto::Contract::try_from(create_contract(
                    SecurityType::Stock,
                    vec![PriceIncrement::new(Decimal::ZERO, Decimal::MAX)],
                    None,
                ))
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_overflowing_lot_size() {
            assert!(matches!(
                proto::Contract::try_from(create_contract(
                    SecurityType::Stock,
                    vec![],
                    Some(Decimal::MAX),
                ))
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }
    }
}
