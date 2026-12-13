//! A portfolio.

mod error;

pub use self::error::PortfolioError;
use crate::{ContractId, Currency, Position};
use alloc::collections::BTreeMap;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A portfolio consisting of cash and held positions.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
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
}

#[cfg(test)]
mod tests {
    use super::*;

    const AAPL_CONTRACT_ID: ContractId = ContractId::new(1);
    const SPY_CONTRACT_ID: ContractId = ContractId::new(2);

    #[expect(clippy::inconsistent_digit_grouping)]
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
    #[expect(clippy::inconsistent_digit_grouping)]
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
}
