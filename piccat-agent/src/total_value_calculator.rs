//! A total value calculator.

mod error;

pub use self::error::TotalValueError;
use alloc::{collections::BTreeMap, sync::Arc};
use piccat::BrokerClient;
use piccat_core::{Currency, Portfolio, PortfolioError};
use rust_decimal::Decimal;
use std::collections::HashMap;

/// A total value calculator.
pub struct TotalValueCalculator {
    broker: Arc<dyn BrokerClient + Send + Sync>,
}

// TODO Move this to Piccat.
impl TotalValueCalculator {
    /// Creates a calculator.
    pub const fn new(broker: Arc<dyn BrokerClient + Send + Sync>) -> Self {
        Self { broker }
    }

    /// Returns total values per currency.
    pub async fn total_values(
        &self,
        portfolio: &Portfolio,
    ) -> Result<BTreeMap<Currency, Decimal>, TotalValueError> {
        self.broker
            .subscribe_market_data(&portfolio.positions().keys().copied().collect())
            .await?;

        let position_currencies = self
            .broker
            .contracts(&portfolio.positions().keys().copied().collect::<Vec<_>>())
            .await?
            .into_iter()
            .map(|contract| (contract.id(), contract.currency()))
            .collect::<HashMap<_, _>>();

        let mut values = portfolio.cash().clone();

        for (contract_id, position) in portfolio.positions() {
            let data = self.broker.market_data(*contract_id).await?;

            *values
                .entry(
                    *position_currencies
                        .get(contract_id)
                        .ok_or(PortfolioError::PositionCurrencyMissing(*contract_id))?,
                )
                .or_insert(Decimal::ZERO) += position.current_value(data.last().or(data.close()));
        }

        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::create_contract;
    use jiff::Timestamp;
    use piccat::StubBrokerClient;
    use piccat_core::{Contract, ContractId, MarketData, Position};

    const AAPL_ID: ContractId = ContractId::new(1);
    const TOYOTA_ID: ContractId = ContractId::new(2);

    fn aapl_contract() -> Contract {
        create_contract(AAPL_ID, "AAPL", Currency::Usd, "SMART")
    }

    fn toyota_contract() -> Contract {
        create_contract(TOYOTA_ID, "7203", Currency::Jpy, "TEST")
    }

    #[tokio::test]
    async fn subscribe_market_data_to_position_contracts() {
        let portfolio = Portfolio::new(
            [(Currency::Usd, Decimal::ZERO)].into(),
            [
                (
                    AAPL_ID,
                    Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                ),
                (
                    TOYOTA_ID,
                    Position::new(Decimal::new(20, 0), Decimal::new(25000, 0)),
                ),
            ]
            .into(),
        );
        let stub = Arc::new(
            StubBrokerClient::new()
                .with_contracts(vec![aapl_contract(), toyota_contract()])
                .with_market_data(AAPL_ID, MarketData::new(AAPL_ID, Timestamp::now()))
                .with_market_data(TOYOTA_ID, MarketData::new(TOYOTA_ID, Timestamp::now())),
        );
        let requests = stub.subscribe_market_data_requests();
        let calculator = TotalValueCalculator::new(stub);

        calculator.total_values(&portfolio).await.unwrap();

        assert_eq!(*requests.lock().await, vec![[AAPL_ID, TOYOTA_ID].into()]);
    }

    #[tokio::test]
    #[expect(clippy::inconsistent_digit_grouping)]
    async fn fall_back_to_cost_basis_without_market_data() {
        let portfolio = Portfolio::new(
            [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
            [(
                AAPL_ID,
                Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
            )]
            .into(),
        );
        let calculator = TotalValueCalculator::new(Arc::new(
            StubBrokerClient::new()
                .with_contracts(vec![aapl_contract()])
                .with_market_data(AAPL_ID, MarketData::new(AAPL_ID, Timestamp::now())),
        ));

        assert_eq!(
            calculator.total_values(&portfolio).await.unwrap(),
            [(
                Currency::Usd,
                Decimal::new(100_000_00, 2) + Decimal::new(15000, 2) * Decimal::new(10, 0),
            )]
            .into(),
        );
    }

    #[tokio::test]
    #[expect(clippy::inconsistent_digit_grouping)]
    async fn use_latest_market_price_when_available() {
        let portfolio = Portfolio::new(
            [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
            [(
                AAPL_ID,
                Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
            )]
            .into(),
        );
        let calculator = TotalValueCalculator::new(Arc::new(
            StubBrokerClient::new()
                .with_contracts(vec![aapl_contract()])
                .with_market_data(
                    AAPL_ID,
                    MarketData::new(AAPL_ID, Timestamp::now())
                        .with_last(Some(Decimal::new(20000, 2))),
                ),
        ));

        assert_eq!(
            calculator.total_values(&portfolio).await.unwrap(),
            [(
                Currency::Usd,
                Decimal::new(100_000_00, 2) + Decimal::new(20000, 2) * Decimal::new(10, 0),
            )]
            .into(),
        );
    }

    #[tokio::test]
    #[expect(clippy::inconsistent_digit_grouping)]
    async fn return_cash_only_for_empty_positions() {
        let portfolio = Portfolio::new(
            [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
            [].into(),
        );
        let calculator = TotalValueCalculator::new(Arc::new(StubBrokerClient::new()));

        assert_eq!(
            calculator.total_values(&portfolio).await.unwrap(),
            [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
        );
    }

    #[tokio::test]
    #[expect(clippy::inconsistent_digit_grouping)]
    async fn aggregate_per_currency() {
        let portfolio = Portfolio::new(
            [
                (Currency::Usd, Decimal::new(100_000_00, 2)),
                (Currency::Jpy, Decimal::new(1_000_000, 0)),
            ]
            .into(),
            [
                (
                    AAPL_ID,
                    Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                ),
                (
                    TOYOTA_ID,
                    Position::new(Decimal::new(20, 0), Decimal::new(25000, 0)),
                ),
            ]
            .into(),
        );
        let calculator = TotalValueCalculator::new(Arc::new(
            StubBrokerClient::new()
                .with_contracts(vec![aapl_contract(), toyota_contract()])
                .with_market_data(AAPL_ID, MarketData::new(AAPL_ID, Timestamp::now()))
                .with_market_data(TOYOTA_ID, MarketData::new(TOYOTA_ID, Timestamp::now())),
        ));

        assert_eq!(
            calculator.total_values(&portfolio).await.unwrap(),
            [
                (
                    Currency::Usd,
                    Decimal::new(100_000_00, 2) + Decimal::new(15000, 2) * Decimal::new(10, 0),
                ),
                (
                    Currency::Jpy,
                    Decimal::new(1_000_000, 0) + Decimal::new(25000, 0) * Decimal::new(20, 0),
                ),
            ]
            .into(),
        );
    }
}
