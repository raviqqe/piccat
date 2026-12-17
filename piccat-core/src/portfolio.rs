//! A portfolio.

mod error;

pub use self::error::PortfolioError;
use crate::{ContractId, Currency, Money, Position};
use alloc::collections::BTreeMap;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A portfolio consisting of cash and held positions.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Portfolio {
    cash: BTreeMap<Currency, Decimal>,
    positions: BTreeMap<ContractId, Position>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    settled_cash: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    buying_power: Option<Money>,
}

impl Portfolio {
    /// Creates a portfolio.
    pub const fn new(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractId, Position>,
    ) -> Self {
        Self {
            cash,
            positions,
            settled_cash: None,
            buying_power: None,
        }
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

    /// Returns settled cash of the whole account in its base currency, unlike
    /// the cash balances by currency.
    pub const fn settled_cash(&self) -> Option<&Money> {
        self.settled_cash.as_ref()
    }

    /// Sets settled cash.
    pub const fn with_settled_cash(mut self, value: Option<Money>) -> Self {
        self.settled_cash = value;
        self
    }

    /// Returns buying power of the whole account in its base currency, unlike
    /// the cash balances by currency.
    pub const fn buying_power(&self) -> Option<&Money> {
        self.buying_power.as_ref()
    }

    /// Sets buying power.
    pub const fn with_buying_power(mut self, value: Option<Money>) -> Self {
        self.buying_power = value;
        self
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
        assert!(portfolio.settled_cash().is_none());
        assert!(portfolio.buying_power().is_none());
    }

    #[test]
    fn set_settled_cash() {
        let portfolio = create_portfolio()
            .with_settled_cash(Some(Money::new(Decimal::new(40_000, 0), Currency::Usd)));

        assert_eq!(
            portfolio.settled_cash(),
            Some(&Money::new(Decimal::new(40_000, 0), Currency::Usd)),
        );
        assert!(portfolio.buying_power().is_none());
    }

    #[test]
    fn set_buying_power() {
        let portfolio = create_portfolio()
            .with_buying_power(Some(Money::new(Decimal::new(160_000, 0), Currency::Usd)));

        assert!(portfolio.settled_cash().is_none());
        assert_eq!(
            portfolio.buying_power(),
            Some(&Money::new(Decimal::new(160_000, 0), Currency::Usd)),
        );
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

    #[test]
    fn round_trip_json_with_settled_cash_and_buying_power() {
        let portfolio = create_portfolio()
            .with_settled_cash(Some(Money::new(Decimal::new(40_000, 0), Currency::Usd)))
            .with_buying_power(Some(Money::new(Decimal::new(160_000, 0), Currency::Usd)));
        let json = serde_json::to_string(&portfolio).unwrap();
        let deserialized: Portfolio = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, portfolio);
    }

    #[test]
    fn skip_missing_settled_cash_and_buying_power_in_json() {
        let json = serde_json::to_string(&create_portfolio()).unwrap();

        assert!(!json.contains("settled_cash"));
        assert!(!json.contains("buying_power"));
    }
}
