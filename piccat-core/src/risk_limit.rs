//! A risk limit.

mod error;

pub use self::error::RiskLimitError;
use crate::{ContractId, Currency, OrderType, OrderValue, Portfolio};
use rust_decimal::Decimal;
use std::collections::HashMap;

/// A risk limit on orders.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RiskLimit {
    max_position_ratio: Decimal,
    min_cash_reserve_ratio: Decimal,
}

impl RiskLimit {
    /// Creates a risk limit.
    pub fn new(
        max_position_ratio: Decimal,
        min_cash_reserve_ratio: Decimal,
    ) -> Result<Self, RiskLimitError> {
        if max_position_ratio < Decimal::ZERO || max_position_ratio > Decimal::ONE {
            return Err(RiskLimitError::MaxPositionRatio(max_position_ratio));
        } else if min_cash_reserve_ratio < Decimal::ZERO || min_cash_reserve_ratio > Decimal::ONE {
            return Err(RiskLimitError::MinCashReserveRatio(min_cash_reserve_ratio));
        }

        Ok(Self {
            max_position_ratio,
            min_cash_reserve_ratio,
        })
    }

    /// Validates a buy order against a portfolio in the currency of the order.
    ///
    /// Positions without prices are valued at their cost bases.
    pub fn validate_buy(
        &self,
        order: &OrderValue,
        currency: Currency,
        portfolio: &Portfolio,
        position_currencies: &HashMap<ContractId, Currency>,
        prices: &HashMap<ContractId, Decimal>,
    ) -> Result<(), RiskLimitError> {
        let cash = portfolio
            .cash()
            .get(&currency)
            .copied()
            .unwrap_or(Decimal::ZERO);
        let total_value = cash
            + portfolio
                .positions()
                .iter()
                .filter(|(contract_id, _)| position_currencies.get(contract_id) == Some(&currency))
                .map(|(contract_id, position)| {
                    position.current_value(prices.get(contract_id).copied())
                })
                .sum::<Decimal>();

        if total_value <= Decimal::ZERO {
            return Err(RiskLimitError::UnhealthyPortfolio);
        }

        let order_value = order.quantity()
            * match order.r#type() {
                OrderType::Limit { price } => price,
                OrderType::Market => *prices
                    .get(&order.contract_id())
                    .ok_or(RiskLimitError::MarketDataMissing(order.contract_id()))?,
            };
        let ratio = (portfolio
            .position(order.contract_id())
            .map(|position| position.current_value(prices.get(&order.contract_id()).copied()))
            .unwrap_or_default()
            + order_value)
            / total_value;

        if ratio > self.max_position_ratio {
            return Err(RiskLimitError::PositionSizeExceeded {
                ratio,
                max_ratio: self.max_position_ratio,
            });
        }

        let ratio = (cash - order_value) / total_value;

        if ratio < self.min_cash_reserve_ratio {
            return Err(RiskLimitError::InsufficientCashReserve {
                ratio,
                min_ratio: self.min_cash_reserve_ratio,
            });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Money, OrderSide, Position, TimeInForce};
    use alloc::collections::BTreeMap;

    const AAPL_ID: ContractId = ContractId::new(1);
    const MSFT_ID: ContractId = ContractId::new(2);
    const TOYOTA_ID: ContractId = ContractId::new(3);

    fn buy_order(r#type: OrderType, quantity: Decimal) -> OrderValue {
        OrderValue::new(AAPL_ID, OrderSide::Buy, r#type, quantity, TimeInForce::Day)
    }

    fn portfolio(cash: Decimal, positions: BTreeMap<ContractId, Position>) -> Portfolio {
        Portfolio::new(
            [(Currency::Usd, cash)].into(),
            positions,
            Money::new(Decimal::ZERO, Currency::Usd),
        )
    }

    fn position_currencies() -> HashMap<ContractId, Currency> {
        [
            (AAPL_ID, Currency::Usd),
            (MSFT_ID, Currency::Usd),
            (TOYOTA_ID, Currency::Jpy),
        ]
        .into()
    }

    fn validate(
        limit: RiskLimit,
        order: &OrderValue,
        portfolio: &Portfolio,
        prices: &HashMap<ContractId, Decimal>,
    ) -> Result<(), RiskLimitError> {
        limit.validate_buy(
            order,
            Currency::Usd,
            portfolio,
            &position_currencies(),
            prices,
        )
    }

    #[test]
    fn accept_minimum_ratios() {
        assert!(RiskLimit::new(Decimal::ZERO, Decimal::ZERO).is_ok());
    }

    #[test]
    fn accept_maximum_ratios() {
        assert!(RiskLimit::new(Decimal::ONE, Decimal::ONE).is_ok());
    }

    #[test]
    fn reject_negative_max_position_ratio() {
        assert_eq!(
            RiskLimit::new(Decimal::new(-1, 1), Decimal::ZERO),
            Err(RiskLimitError::MaxPositionRatio(Decimal::new(-1, 1))),
        );
    }

    #[test]
    fn reject_max_position_ratio_above_one() {
        assert_eq!(
            RiskLimit::new(Decimal::new(11, 1), Decimal::ZERO),
            Err(RiskLimitError::MaxPositionRatio(Decimal::new(11, 1))),
        );
    }

    #[test]
    fn reject_negative_min_cash_reserve_ratio() {
        assert_eq!(
            RiskLimit::new(Decimal::ONE, Decimal::new(-1, 1)),
            Err(RiskLimitError::MinCashReserveRatio(Decimal::new(-1, 1))),
        );
    }

    #[test]
    fn reject_min_cash_reserve_ratio_above_one() {
        assert_eq!(
            RiskLimit::new(Decimal::ONE, Decimal::new(11, 1)),
            Err(RiskLimitError::MinCashReserveRatio(Decimal::new(11, 1))),
        );
    }

    #[test]
    fn accept_order_within_limit() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::new(5, 1), Decimal::new(1, 1)).unwrap(),
                &buy_order(OrderType::Market, Decimal::new(2, 0)),
                &portfolio(Decimal::new(1000, 0), Default::default()),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Ok(()),
        );
    }

    #[test]
    fn accept_order_at_limit() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::ONE, Decimal::ZERO).unwrap(),
                &buy_order(OrderType::Market, Decimal::new(10, 0)),
                &portfolio(Decimal::new(1000, 0), Default::default()),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Ok(()),
        );
    }

    #[test]
    fn use_limit_price_without_market_price() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::new(5, 1), Decimal::ZERO).unwrap(),
                &buy_order(
                    OrderType::Limit {
                        price: Decimal::new(100, 0)
                    },
                    Decimal::new(6, 0),
                ),
                &portfolio(Decimal::new(1000, 0), Default::default()),
                &Default::default(),
            ),
            Err(RiskLimitError::PositionSizeExceeded {
                ratio: Decimal::new(6, 1),
                max_ratio: Decimal::new(5, 1),
            }),
        );
    }

    #[test]
    fn reject_unhealthy_portfolio() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::ONE, Decimal::ZERO).unwrap(),
                &buy_order(OrderType::Market, Decimal::ONE),
                &portfolio(Decimal::ZERO, Default::default()),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Err(RiskLimitError::UnhealthyPortfolio),
        );
    }

    #[test]
    fn reject_market_order_without_price() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::ONE, Decimal::ZERO).unwrap(),
                &buy_order(OrderType::Market, Decimal::ONE),
                &portfolio(Decimal::new(1000, 0), Default::default()),
                &Default::default(),
            ),
            Err(RiskLimitError::MarketDataMissing(AAPL_ID)),
        );
    }

    #[test]
    fn reject_position_size_exceeding_limit() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::new(5, 1), Decimal::ZERO).unwrap(),
                &buy_order(OrderType::Market, Decimal::new(6, 0)),
                &portfolio(Decimal::new(1000, 0), Default::default()),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Err(RiskLimitError::PositionSizeExceeded {
                ratio: Decimal::new(6, 1),
                max_ratio: Decimal::new(5, 1),
            }),
        );
    }

    #[test]
    fn include_existing_position_in_position_size() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::new(5, 1), Decimal::ZERO).unwrap(),
                &buy_order(OrderType::Market, Decimal::new(2, 0)),
                &portfolio(
                    Decimal::new(500, 0),
                    [(
                        AAPL_ID,
                        Position::new(Decimal::new(5, 0), Decimal::new(80, 0))
                    )]
                    .into(),
                ),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Err(RiskLimitError::PositionSizeExceeded {
                ratio: Decimal::new(7, 1),
                max_ratio: Decimal::new(5, 1),
            }),
        );
    }

    #[test]
    fn reject_insufficient_cash_reserve() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::ONE, Decimal::new(5, 1)).unwrap(),
                &buy_order(OrderType::Market, Decimal::new(6, 0)),
                &portfolio(Decimal::new(1000, 0), Default::default()),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Err(RiskLimitError::InsufficientCashReserve {
                ratio: Decimal::new(4, 1),
                min_ratio: Decimal::new(5, 1),
            }),
        );
    }

    #[test]
    fn value_position_without_price_at_cost_basis() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::new(5, 1), Decimal::ZERO).unwrap(),
                &buy_order(OrderType::Market, Decimal::new(5, 0)),
                &portfolio(
                    Decimal::new(500, 0),
                    [(
                        MSFT_ID,
                        Position::new(Decimal::new(10, 0), Decimal::new(50, 0))
                    )]
                    .into(),
                ),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Ok(()),
        );
    }

    #[test]
    fn exclude_positions_in_other_currencies() {
        assert_eq!(
            validate(
                RiskLimit::new(Decimal::new(5, 1), Decimal::ZERO).unwrap(),
                &buy_order(OrderType::Market, Decimal::new(6, 0)),
                &portfolio(
                    Decimal::new(1000, 0),
                    [(
                        TOYOTA_ID,
                        Position::new(Decimal::new(100, 0), Decimal::new(3000, 0))
                    )]
                    .into(),
                ),
                &[(AAPL_ID, Decimal::new(100, 0))].into(),
            ),
            Err(RiskLimitError::PositionSizeExceeded {
                ratio: Decimal::new(6, 1),
                max_ratio: Decimal::new(5, 1),
            }),
        );
    }
}
