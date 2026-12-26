use super::{DecodeError, EncodeError, common::decode_currency};
use crate::grpc::proto;
use piccat_core::{Contract, PriceIncrement};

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
    use piccat_core::{ContractId, Currency};
    use rust_decimal::Decimal;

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
            price_increments: Vec<PriceIncrement>,
            lot_size: Option<Decimal>,
        ) -> Contract {
            Contract::new(
                ContractId::new(42),
                "7203".into(),
                Currency::Jpy,
                "TSEJ".into(),
                price_increments,
                lot_size,
            )
        }

        fn sample() -> Contract {
            create_contract(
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
        fn round_trip_without_lot_size() {
            let contract = create_contract(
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
                proto::Contract::try_from(create_contract(vec![], Some(Decimal::MAX))).unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }
    }
}
