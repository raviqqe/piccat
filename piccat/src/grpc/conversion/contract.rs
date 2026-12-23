use super::{DecodeError, EncodeError, common::decode_currency};
use crate::grpc::proto;
use piccat_core::{Contract, ContractDetails, PriceIncrement, SecurityType};

impl From<SecurityType> for proto::SecurityType {
    fn from(security_type: SecurityType) -> Self {
        match security_type {
            SecurityType::Etf => Self::Etf,
            SecurityType::Stock => Self::Stock,
        }
    }
}

impl TryFrom<proto::SecurityType> for SecurityType {
    type Error = DecodeError;

    fn try_from(security_type: proto::SecurityType) -> Result<Self, Self::Error> {
        Ok(match security_type {
            proto::SecurityType::Etf => Self::Etf,
            proto::SecurityType::Stock => Self::Stock,
            proto::SecurityType::Unspecified => return Err(DecodeError::UnknownEnum(0)),
        })
    }
}

fn decode_security_type(tag: i32) -> Result<SecurityType, DecodeError> {
    proto::SecurityType::try_from(tag)?.try_into()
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

impl TryFrom<&ContractDetails> for proto::ContractDetails {
    type Error = EncodeError;

    fn try_from(details: &ContractDetails) -> Result<Self, Self::Error> {
        Ok(Self {
            security_type: proto::SecurityType::from(details.security_type()) as i32,
            price_increments: details
                .price_increments()
                .iter()
                .copied()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            lot_size: details.lot_size().map(TryInto::try_into).transpose()?,
        })
    }
}

impl TryFrom<proto::ContractDetails> for ContractDetails {
    type Error = DecodeError;

    fn try_from(message: proto::ContractDetails) -> Result<Self, Self::Error> {
        Ok(Self::new(
            decode_security_type(message.security_type)?,
            message
                .price_increments
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            message.lot_size.map(TryInto::try_into).transpose()?,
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
            details: contract.details().map(TryInto::try_into).transpose()?,
        })
    }
}

impl TryFrom<proto::Contract> for Contract {
    type Error = DecodeError;

    fn try_from(message: proto::Contract) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message.id.ok_or(DecodeError::MissingField("id"))?.into(),
            message.symbol,
            decode_currency(message.currency)?,
            message.exchange,
        )
        .with_details(message.details.map(TryInto::try_into).transpose()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use piccat_core::{ContractId, Currency};
    use rust_decimal::Decimal;

    mod security_type {
        use super::*;

        #[test]
        fn round_trip_each_variant() {
            for security_type in [SecurityType::Etf, SecurityType::Stock] {
                assert_eq!(
                    SecurityType::try_from(proto::SecurityType::from(security_type)).unwrap(),
                    security_type,
                );
            }
        }

        #[test]
        fn reject_unspecified() {
            assert_eq!(
                SecurityType::try_from(proto::SecurityType::Unspecified).unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_security_type(99).unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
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

    mod contract_details {
        use super::*;

        fn sample() -> ContractDetails {
            ContractDetails::new(
                SecurityType::Stock,
                vec![
                    PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 1)),
                    PriceIncrement::new(Decimal::new(10_000, 0), Decimal::new(5, 1)),
                ],
                Some(Decimal::new(100, 0)),
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                ContractDetails::try_from(proto::ContractDetails::try_from(&sample()).unwrap())
                    .unwrap(),
                sample(),
            );
        }

        #[test]
        fn round_trip_without_lot_size() {
            let details = ContractDetails::new(SecurityType::Etf, vec![], None);

            assert_eq!(
                ContractDetails::try_from(proto::ContractDetails::try_from(&details).unwrap())
                    .unwrap(),
                details,
            );
        }

        #[test]
        fn reject_unspecified_security_type() {
            assert_eq!(
                ContractDetails::try_from(proto::ContractDetails {
                    security_type: proto::SecurityType::Unspecified as i32,
                    ..proto::ContractDetails::try_from(&sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn reject_unknown_security_type() {
            assert_eq!(
                ContractDetails::try_from(proto::ContractDetails {
                    security_type: 99,
                    ..proto::ContractDetails::try_from(&sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }

        #[test]
        fn reject_price_increment_without_increment() {
            assert_eq!(
                ContractDetails::try_from(proto::ContractDetails {
                    price_increments: vec![proto::PriceIncrement {
                        lower_bound: Some(Decimal::ZERO.try_into().unwrap()),
                        increment: None,
                    }],
                    ..proto::ContractDetails::try_from(&sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("increment"),
            );
        }

        #[test]
        fn reject_overflowing_lot_size() {
            assert!(matches!(
                proto::ContractDetails::try_from(&ContractDetails::new(
                    SecurityType::Stock,
                    vec![],
                    Some(Decimal::MAX),
                ))
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }
    }

    mod contract {
        use super::*;

        fn sample() -> Contract {
            Contract::new(
                ContractId::new(42),
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            )
        }

        fn sample_details() -> ContractDetails {
            ContractDetails::new(
                SecurityType::Stock,
                vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 2))],
                None,
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                Contract::try_from(proto::Contract::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn round_trip_with_details() {
            let contract = sample().with_details(Some(sample_details()));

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
                    symbol: "AAPL".into(),
                    currency: proto::Currency::Usd as i32,
                    exchange: "SMART".into(),
                    details: None,
                })
                .unwrap_err(),
                DecodeError::MissingField("id"),
            );
        }

        #[test]
        fn reject_unknown_currency() {
            assert_eq!(
                Contract::try_from(proto::Contract {
                    id: Some(proto::ContractId { value: 1 }),
                    symbol: "AAPL".into(),
                    currency: 99,
                    exchange: "SMART".into(),
                    details: None,
                })
                .unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }

        #[test]
        fn reject_details_with_unspecified_security_type() {
            assert_eq!(
                Contract::try_from(proto::Contract {
                    details: Some(proto::ContractDetails::default()),
                    ..proto::Contract::try_from(sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn reject_details_with_overflowing_price_increment() {
            assert!(matches!(
                proto::Contract::try_from(sample().with_details(Some(ContractDetails::new(
                    SecurityType::Stock,
                    vec![PriceIncrement::new(Decimal::ZERO, Decimal::MAX)],
                    None,
                ))))
                .unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }
    }
}
