//! A total value calculator.

use crate::{
    Currency, Portfolio,
    broker::{Broker, BrokerError},
};
use alloc::{collections::BTreeMap, sync::Arc};
use rust_decimal::Decimal;
use std::collections::HashMap;

/// A total value calculator.
pub struct TotalValueCalculator {
    broker: Arc<Broker>,
}

impl TotalValueCalculator {
    /// Creates a calculator.
    pub async fn new(broker: Arc<Broker>) -> Result<Self, BrokerError> {
        broker
            .subscribe_contracts(
                &broker
                    .portfolio()
                    .await?
                    .positions()
                    .keys()
                    .copied()
                    .collect(),
            )
            .await?;

        Ok(Self { broker })
    }

    /// Returns total values per currency.
    pub async fn total_values(
        &self,
        portfolio: &Portfolio,
    ) -> Result<BTreeMap<Currency, Decimal>, BrokerError> {
        let mut prices = HashMap::new();

        for &contract_id in portfolio.positions().keys() {
            let data = self.broker.market_data(contract_id).await?;

            if let Some(price) = data.last().or(data.close()) {
                prices.insert(contract_id, price);
            }
        }

        Ok(portfolio.total_values(
            &self
                .broker
                .list_contracts(&portfolio.positions().keys().copied().collect::<Vec<_>>())
                .await?
                .into_iter()
                .map(|contract| (contract.id(), contract.currency()))
                .collect(),
            &prices,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ContractStore, ContractValue, Position, PriceTickStore, Tick, TickType, TursoContractStore,
        TursoExternalOrderStore, TursoPriceTickStore, TursoSizeTickStore,
        broker_client::StubBrokerClient, permanent_job_processor::PermanentJobProcessor,
        store::turso::create_test_database, timer::ClockTimer,
    };
    use chrono::Utc;
    use turso::Database;

    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_positions() -> BTreeMap<ContractValue, Position> {
        [(
            ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    async fn create_database_with_sample_contract() -> Database {
        let database = create_test_database().await;

        TursoContractStore::new(database.clone())
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        database
    }

    async fn create_broker(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
    ) -> (Arc<Broker>, Arc<TursoPriceTickStore>) {
        let database = create_database_with_sample_contract().await;
        let timer = Arc::new(ClockTimer::new());
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));

        let broker = Arc::new(Broker::new(
            Arc::new(StubBrokerClient::new(cash, positions, vec![])),
            Arc::new(TursoContractStore::new(database.clone())),
            price_tick_store.clone(),
            Arc::new(TursoSizeTickStore::new(database.clone())),
            Arc::new(TursoExternalOrderStore::new(database, timer)),
            Arc::new(PermanentJobProcessor::new()),
        ));

        (broker, price_tick_store)
    }

    #[tokio::test]
    async fn subscribe_positions_on_construction() {
        let (broker, _) = create_broker(sample_cash(), sample_positions()).await;
        let portfolio = broker.portfolio().await.unwrap();
        let contract_id = *portfolio.positions().keys().next().unwrap();

        TotalValueCalculator::new(broker.clone()).await.unwrap();

        assert!(broker.is_subscribed(contract_id).await);
    }

    #[tokio::test]
    async fn fall_back_to_cost_basis_without_market_data() {
        let (broker, _) = create_broker(sample_cash(), sample_positions()).await;
        let calculator = TotalValueCalculator::new(broker.clone()).await.unwrap();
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
        let (broker, price_tick_store) = create_broker(sample_cash(), sample_positions()).await;
        let calculator = TotalValueCalculator::new(broker.clone()).await.unwrap();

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
        let (broker, _) = create_broker(sample_cash(), Default::default()).await;
        let calculator = TotalValueCalculator::new(broker.clone()).await.unwrap();
        let portfolio = broker.portfolio().await.unwrap();

        assert_eq!(
            calculator.total_values(&portfolio).await.unwrap(),
            [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
        );
    }
}
