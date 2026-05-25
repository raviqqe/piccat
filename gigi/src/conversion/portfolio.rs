use super::common::decode_currency;
use crate::{error::ConversionError, proto};
use hathaway::{Portfolio, Position};
use rust_decimal::Decimal;

impl TryFrom<Position> for proto::Position {
    type Error = ConversionError;

    fn try_from(position: Position) -> Result<Self, Self::Error> {
        Ok(Self {
            quantity: Some(position.quantity().try_into()?),
            average_cost: Some(position.average_cost().try_into()?),
        })
    }
}

impl TryFrom<proto::Position> for Position {
    type Error = ConversionError;

    fn try_from(message: proto::Position) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .quantity
                .ok_or(ConversionError::MissingField("position.quantity"))?
                .try_into()?,
            message
                .average_cost
                .ok_or(ConversionError::MissingField("position.average_cost"))?
                .try_into()?,
        ))
    }
}

impl TryFrom<Portfolio> for proto::Portfolio {
    type Error = ConversionError;

    fn try_from(portfolio: Portfolio) -> Result<Self, Self::Error> {
        Ok(Self {
            cash: portfolio
                .cash()
                .iter()
                .map(|(&currency, &amount)| {
                    Ok(proto::CashBalance {
                        currency: proto::Currency::from(currency) as i32,
                        amount: Some(amount.try_into()?),
                    })
                })
                .collect::<Result<_, ConversionError>>()?,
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
                .collect::<Result<_, ConversionError>>()?,
        })
    }
}

impl TryFrom<proto::Portfolio> for Portfolio {
    type Error = ConversionError;

    fn try_from(message: proto::Portfolio) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .cash
                .into_iter()
                .map(|balance| {
                    Ok((
                        decode_currency(balance.currency)?,
                        Decimal::try_from(
                            balance
                                .amount
                                .ok_or(ConversionError::MissingField("cash_balance.amount"))?,
                        )?,
                    ))
                })
                .collect::<Result<_, ConversionError>>()?,
            message
                .positions
                .into_iter()
                .map(|entry| {
                    Ok((
                        entry
                            .contract_id
                            .ok_or(ConversionError::MissingField(
                                "portfolio_position.contract_id",
                            ))?
                            .into(),
                        Position::try_from(entry.position.ok_or(
                            ConversionError::MissingField("portfolio_position.position"),
                        )?)?,
                    ))
                })
                .collect::<Result<_, ConversionError>>()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hathaway::{ContractId, Currency};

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
                ConversionError::MissingField("position.quantity"),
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
        fn round_trip_empty() {
            assert_eq!(
                Portfolio::try_from(
                    proto::Portfolio::try_from(Portfolio::new(
                        Default::default(),
                        Default::default(),
                    ))
                    .unwrap()
                )
                .unwrap(),
                Portfolio::new(Default::default(), Default::default()),
            );
        }

        #[test]
        fn reject_missing_cash_amount() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio {
                    cash: vec![proto::CashBalance {
                        currency: proto::Currency::Usd as i32,
                        amount: None,
                    }],
                    positions: vec![],
                })
                .unwrap_err(),
                ConversionError::MissingField("cash_balance.amount"),
            );
        }

        #[test]
        fn reject_missing_position_contract_id() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio {
                    cash: vec![],
                    positions: vec![proto::PortfolioPosition {
                        contract_id: None,
                        position: Some(
                            Position::new(Decimal::ONE, Decimal::ONE)
                                .try_into()
                                .unwrap()
                        ),
                    }],
                })
                .unwrap_err(),
                ConversionError::MissingField("portfolio_position.contract_id"),
            );
        }

        #[test]
        fn reject_missing_position_value() {
            assert_eq!(
                Portfolio::try_from(proto::Portfolio {
                    cash: vec![],
                    positions: vec![proto::PortfolioPosition {
                        contract_id: Some(proto::ContractId { value: 1 }),
                        position: None,
                    }],
                })
                .unwrap_err(),
                ConversionError::MissingField("portfolio_position.position"),
            );
        }
    }
}
