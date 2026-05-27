//! A total value calculator.

use crate::broker::{Broker, BrokerError};
use alloc::{collections::BTreeMap, sync::Arc};
use mafty::{Currency, Portfolio, PortfolioError};
use rust_decimal::Decimal;
use std::collections::HashMap;

/// A total value calculator.
pub struct TotalValueCalculator {
    broker: Arc<Broker>,
}

impl TotalValueCalculator {
    /// Creates a calculator.
    pub const fn new(broker: Arc<Broker>) -> Self {
        Self { broker }
    }

    /// Returns total values per currency.
    pub async fn total_values(
        &self,
        portfolio: &Portfolio,
    ) -> Result<BTreeMap<Currency, Decimal>, BrokerError> {
        self.broker
            .subscribe_market_data(&portfolio.positions().keys().copied().collect())
            .await?;

        let position_currencies = self
            .broker
            .list_contracts(&portfolio.positions().keys().copied().collect::<Vec<_>>())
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
    use crate::{
        ContractStore, PriceTickStore, TursoBarStore, TursoContractStore, TursoExternalOrderStore,
        TursoNewsStore, TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore,
        broker_client::StubBrokerClient, store::turso::create_test_database,
    };
    use chrono::Utc;
    use mafty::{
        ContractValue, Position, Tick, TickType, job::TransientJobProcessor, timer::ClockTimer,
    };

    fn sample_aapl_contract() -> ContractValue {
        ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into())
    }

    fn sample_toyota_contract() -> ContractValue {
        ContractValue::new("7203".into(), Currency::Jpy, "TEST".into())
    }

    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_positions() -> BTreeMap<ContractValue, Position> {
        [(
            sample_aapl_contract(),
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    async fn create_broker(
        contracts: &[ContractValue],
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
    ) -> (Arc<Broker>, Arc<TursoPriceTickStore>) {
        let database = create_test_database().await;
        let contract_store = TursoContractStore::new(database.clone());

        for contract in contracts {
            contract_store.create(contract).await.unwrap();
        }

        let timer = Arc::new(ClockTimer::new());
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));

        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(cash, positions, vec![])),
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        (broker, price_tick_store)
    }

    #[tokio::test]
    async fn subscribe_positions_on_total_values() {
        let (broker, _) =
            create_broker(&[sample_aapl_contract()], sample_cash(), sample_positions()).await;
        let portfolio = broker.portfolio().await.unwrap();
        let contract_id = *portfolio.positions().keys().next().unwrap();
        let calculator = TotalValueCalculator::new(broker.clone());

        assert!(!broker.is_market_data_subscribed(contract_id).await);

        calculator.total_values(&portfolio).await.unwrap();

        assert!(broker.is_market_data_subscribed(contract_id).await);
    }

    #[tokio::test]
    async fn fall_back_to_cost_basis_without_market_data() {
        let (broker, _) =
            create_broker(&[sample_aapl_contract()], sample_cash(), sample_positions()).await;
        let calculator = TotalValueCalculator::new(broker.clone());
        let portfolio = broker.portfolio().await.unwrap();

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
    async fn use_latest_market_price_when_available() {
        let (broker, price_tick_store) =
            create_broker(&[sample_aapl_contract()], sample_cash(), sample_positions()).await;
        let calculator = TotalValueCalculator::new(broker.clone());

        let portfolio = broker.portfolio().await.unwrap();
        let contract_id = *portfolio.positions().keys().next().unwrap();

        price_tick_store
            .create(
                contract_id,
                &[Tick::new(
                    TickType::Last,
                    Decimal::new(20000, 2),
                    Utc::now(),
                )],
            )
            .await
            .unwrap();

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
    async fn return_cash_only_for_empty_positions() {
        let (broker, _) =
            create_broker(&[sample_aapl_contract()], sample_cash(), Default::default()).await;
        let calculator = TotalValueCalculator::new(broker.clone());
        let portfolio = broker.portfolio().await.unwrap();

        assert_eq!(
            calculator.total_values(&portfolio).await.unwrap(),
            [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
        );
    }

    #[tokio::test]
    async fn aggregate_per_currency() {
        let (broker, _) = create_broker(
            &[sample_aapl_contract(), sample_toyota_contract()],
            [
                (Currency::Usd, Decimal::new(100_000_00, 2)),
                (Currency::Jpy, Decimal::new(1_000_000, 0)),
            ]
            .into(),
            [
                (
                    sample_aapl_contract(),
                    Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                ),
                (
                    sample_toyota_contract(),
                    Position::new(Decimal::new(20, 0), Decimal::new(25000, 0)),
                ),
            ]
            .into(),
        )
        .await;
        let calculator = TotalValueCalculator::new(broker.clone());
        let portfolio = broker.portfolio().await.unwrap();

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
