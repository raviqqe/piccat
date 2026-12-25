use super::{DecodeError, EncodeError};
use crate::grpc::proto;
use piccat_core::{Money, Portfolio, Position};

impl TryFrom<Position> for proto::Position {
    type Error = EncodeError;

    fn try_from(position: Position) -> Result<Self, Self::Error> {
        Ok(Self {
            quantity: Some(position.quantity().try_into()?),
            average_cost: Some(position.average_cost().try_into()?),
        })
    }
}

impl TryFrom<proto::Position> for Position {
    type Error = DecodeError;

    fn try_from(message: proto::Position) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .quantity
                .ok_or(DecodeError::MissingField("quantity"))?
                .try_into()?,
            message
                .average_cost
                .ok_or(DecodeError::MissingField("average_cost"))?
                .try_into()?,
        ))
    }
}

impl TryFrom<Portfolio> for proto::Portfolio {
    type Error = EncodeError;

    fn try_from(portfolio: Portfolio) -> Result<Self, Self::Error> {
        Ok(Self {
            cash: portfolio
                .cash()
                .iter()
                .map(|(&currency, &amount)| Money::new(amount, currency).try_into())
                .collect::<Result<_, _>>()?,
            positions: portfolio
                .positions()
                .iter()
                .map(|(&contract_id, position)| {
                    Ok(proto::PortfolioPosition {
                        contract_id: Some(contract_id.into()),
                        position: Some(proto::Position {
                            quantity: Some(position.quantity().try_into()?),
                            average_cost: Some(position.average_cost().try_into()?),
                        }),
                    })
                })
                .collect::<Result<_, EncodeError>>()?,
            settled_cash: portfolio
                .settled_cash()
                .map(TryInto::try_into)
                .transpose()?,
            buying_power: Some(portfolio.buying_power().try_into()?),
        })
    }
}

impl TryFrom<proto::Portfolio> for Portfolio {
    type Error = DecodeError;

    fn try_from(message: proto::Portfolio) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .cash
                .into_iter()
                .map(|money| Money::try_from(money).map(|money| (money.currency(), money.amount())))
                .collect::<Result<_, _>>()?,
            message
                .positions
                .into_iter()
                .map(|entry| {
                    Ok((
                        entry
                            .contract_id
                            .ok_or(DecodeError::MissingField("contract_id"))?
                            .into(),
                        Position::try_from(
                            entry
                                .position
                                .ok_or(DecodeError::MissingField("position"))?,
                        )?,
                    ))
                })
                .collect::<Result<_, DecodeError>>()?,
            message
                .buying_power
                .ok_or(DecodeError::MissingField("buying_power"))?
                .try_into()?,
        )
        .with_settled_cash(message.settled_cash.map(TryInto::try_into).transpose()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use piccat_core::{ContractId, Currency};
    use rust_decimal::Decimal;

    mod position {
        use super::*;

        fn sample() -> Position {
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2))
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                Position::try_from(proto::Position::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn reject_missing_quantity() {
            assert_eq!(
                Position::try_from(proto::Position {
                    quantity: None,
                    average_cost: Some(Decimal::ZERO.try_into().unwrap()),
                })
                .unwrap_err(),
                DecodeError::MissingField("quantity"),
            );
        }
    }

    mod portfolio {
        use super::*;

        fn sample() -> Portfolio {
            Portfolio::new(
                [
                    (Currency::Usd, Decimal::new(5_000_000, 2)),
                    (Currency::Eur, Decimal::new(1_000_000, 2)),
                ]
                .into(),
                [
                    (
                        ContractId::new(1),
                        Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                    ),
                    (
                        ContractId::new(2),
                        Position::new(Decimal::new(20, 0), Decimal::new(45000, 2)),
                    ),
                ]
                .into(),
                Money::new(Decimal::new(16_000_000, 2), Currency::Usd),
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn round_trip_with_settled_cash() {
            let portfolio = sample()
                .with_settled_cash(Some(Money::new(Decimal::new(4_000_000, 2), Currency::Usd)));

            assert_eq!(
                Portfolio::try_from(proto::Portfolio::try_from(portfolio.clone()).unwrap())
                    .unwrap(),
                portfolio,
            );
        }

        #[test]
        fn round_trip_empty() {
            assert_eq!(
                Portfolio::try_from(
                    proto::Portfolio::try_from(Portfolio::new(
                        Default::default(),
                        Default::default(),
                        Money::new(Decimal::ZERO, Currency::Usd),
                    ))
                    .unwrap()
                )
                .unwrap(),
                Portfolio::new(
                    Default::default(),
                    Default::default(),
                    Money::new(Decimal::ZERO, Currency::Usd),
                ),
            );
        }

        #[test]
        fn reject_missing_cash_amount() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio {
                    cash: vec![proto::Money {
                        currency: proto::Currency::Usd as i32,
                        amount: None,
                    }],
                    ..Default::default()
                })
                .unwrap_err(),
                DecodeError::MissingField("amount"),
            );
        }

        #[test]
        fn reject_missing_position_contract_id() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio {
                    positions: vec![proto::PortfolioPosition {
                        contract_id: None,
                        position: Some(
                            Position::new(Decimal::ONE, Decimal::ONE)
                                .try_into()
                                .unwrap()
                        ),
                    }],
                    ..Default::default()
                })
                .unwrap_err(),
                DecodeError::MissingField("contract_id"),
            );
        }

        #[test]
        fn reject_missing_position_value() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio {
                    positions: vec![proto::PortfolioPosition {
                        contract_id: Some(proto::ContractId { value: 1 }),
                        position: None,
                    }],
                    ..Default::default()
                })
                .unwrap_err(),
                DecodeError::MissingField("position"),
            );
        }

        #[test]
        fn reject_missing_buying_power() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio {
                    buying_power: None,
                    ..proto::Portfolio::try_from(sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("buying_power"),
            );
        }
    }
}
