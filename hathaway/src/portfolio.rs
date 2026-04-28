//! A portfolio.

mod error;

pub use self::error::PortfolioError;
use crate::{ContractId, Currency, Position};
use alloc::collections::BTreeMap;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// A portfolio consisting of cash and held positions.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Portfolio {
    cash: BTreeMap<Currency, Decimal>,
    positions: BTreeMap<ContractId, Position>,
}

impl Portfolio {
    /// Creates a portfolio.
    pub const fn new(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractId, Position>,
    ) -> Self {
        Self { cash, positions }
    }

    /// Returns cash balances by currency.
    pub const fn cash(&self) -> &BTreeMap<Currency, Decimal> {
        &self.cash
    }

    /// Returns all held positions.
    pub const fn positions(&self) -> &BTreeMap<ContractId, Position> {
        &self.positions
    }

    /// Finds a position by its contract ID.
    pub fn position(&self, contract_id: ContractId) -> Option<&Position> {
        self.positions.get(&contract_id)
    }

    /// Returns total values.
    pub fn total_values(
        &self,
        // TODO Merge these parameters?
        position_currencies: &HashMap<ContractId, Currency>,
        position_prices: &HashMap<ContractId, Decimal>,
    ) -> Result<BTreeMap<Currency, Decimal>, PortfolioError> {
        let mut values = self.cash.clone();

        for (contract_id, position) in &self.positions {
            let currency = position_currencies
                .get(contract_id)
                .ok_or(PortfolioError::PositionCurrencyMissing(*contract_id))?;

            *values.entry(*currency).or_insert(Decimal::ZERO) +=
                position.current_value(position_prices.get(contract_id).copied());
        }

        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AAPL_CONTRACT_ID: ContractId = ContractId::new(1);
    const SPY_CONTRACT_ID: ContractId = ContractId::new(2);

    fn create_portfolio() -> Portfolio {
        Portfolio::new(
            [(Currency::Usd, Decimal::new(50_000_00, 2))].into(),
            [
                (
                    AAPL_CONTRACT_ID,
                    Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                ),
                (
                    SPY_CONTRACT_ID,
                    Position::new(Decimal::new(20, 0), Decimal::new(45000, 2)),
                ),
            ]
            .into(),
        )
    }

    #[test]
    fn create() {
        let portfolio = create_portfolio();

        assert_eq!(portfolio.cash()[&Currency::Usd], Decimal::new(50_000_00, 2));
        assert_eq!(portfolio.positions().len(), 2);
    }

    #[test]
    fn find_position() {
        assert_eq!(
            create_portfolio()
                .position(AAPL_CONTRACT_ID)
                .unwrap()
                .quantity(),
            Decimal::new(10, 0),
        );
    }

    #[test]
    fn find_missing_position() {
        assert!(create_portfolio().position(ContractId::new(0)).is_none());
    }

    #[test]
    fn round_trip_json() {
        let portfolio = create_portfolio();
        let json = serde_json::to_string(&portfolio).unwrap();
        let deserialized: Portfolio = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, portfolio);
    }

    mod total_value {
        use super::*;

        fn position_currencies() -> HashMap<ContractId, Currency> {
            [
                (AAPL_CONTRACT_ID, Currency::Usd),
                (SPY_CONTRACT_ID, Currency::Usd),
            ]
            .into()
        }

        #[test]
        fn sum_cash_and_market_values() {
            assert_eq!(
                create_portfolio().total_values(
                    &position_currencies(),
                    &[
                        (AAPL_CONTRACT_ID, Decimal::new(20000, 2)),
                        (SPY_CONTRACT_ID, Decimal::new(50000, 2)),
                    ]
                    .into(),
                ),
                Ok([(
                    Currency::Usd,
                    Decimal::new(50_000_00, 2)
                        + Decimal::new(20000, 2) * Decimal::new(10, 0)
                        + Decimal::new(50000, 2) * Decimal::new(20, 0),
                )]
                .into()),
            );
        }

        #[test]
        fn fall_back_to_cost_basis_without_price() {
            assert_eq!(
                create_portfolio().total_values(&position_currencies(), &Default::default()),
                Ok([(
                    Currency::Usd,
                    Decimal::new(50_000_00, 2)
                        + Decimal::new(15000, 2) * Decimal::new(10, 0)
                        + Decimal::new(45000, 2) * Decimal::new(20, 0),
                )]
                .into()),
            );
        }

        #[test]
        fn fail_for_position_with_unknown_currency() {
            assert_eq!(
                create_portfolio().total_values(
                    &[(AAPL_CONTRACT_ID, Currency::Usd)].into(),
                    &Default::default(),
                ),
                Err(PortfolioError::PositionCurrencyMissing(SPY_CONTRACT_ID)),
            );
        }

        #[test]
        fn aggregate_per_currency() {
            assert_eq!(
                create_portfolio().total_values(
                    &[
                        (AAPL_CONTRACT_ID, Currency::Usd),
                        (SPY_CONTRACT_ID, Currency::Jpy),
                    ]
                    .into(),
                    &Default::default(),
                ),
                Ok([
                    (
                        Currency::Usd,
                        Decimal::new(50_000_00, 2) + Decimal::new(15000, 2) * Decimal::new(10, 0),
                    ),
                    (Currency::Jpy, Decimal::new(45000, 2) * Decimal::new(20, 0)),
                ]
                .into()),
            );
        }

        #[test]
        fn include_cash_only_currencies() {
            assert_eq!(
                Portfolio::new(
                    [
                        (Currency::Usd, Decimal::new(10_000_00, 2)),
                        (Currency::Jpy, Decimal::new(1_000_000, 0)),
                    ]
                    .into(),
                    Default::default(),
                )
                .total_values(&Default::default(), &Default::default()),
                Ok([
                    (Currency::Usd, Decimal::new(10_000_00, 2)),
                    (Currency::Jpy, Decimal::new(1_000_000, 0)),
                ]
                .into()),
            );
        }

        #[test]
        fn return_empty_for_empty_portfolio() {
            assert_eq!(
                Portfolio::new(Default::default(), Default::default())
                    .total_values(&Default::default(), &Default::default()),
                Ok(Default::default()),
            );
        }
    }
}
