//! A portfolio monitor.

use crate::{Error, TotalValueCalculator, broker::Broker};
use alloc::sync::Arc;
use core::time::Duration;
use mafty::{StoreError, timer::Timer};
use opentelemetry::{
    KeyValue,
    metrics::{Gauge, Meter},
};
use std::collections::HashMap;
use tracing::info;

/// A portfolio monitor.
pub struct PortfolioMonitor {
    broker: Arc<Broker>,
    total_value_calculator: Arc<TotalValueCalculator>,
    timer: Arc<dyn Timer + Send + Sync>,
    interval: Duration,
    cash: Gauge<f64>,
    position: Gauge<f64>,
    total_value: Gauge<f64>,
}

impl PortfolioMonitor {
    /// Creates a portfolio monitor.
    pub fn new(
        broker: Arc<Broker>,
        total_value_calculator: Arc<TotalValueCalculator>,
        timer: Arc<dyn Timer + Send + Sync>,
        interval: Duration,
        meter: &Meter,
    ) -> Self {
        Self {
            broker,
            total_value_calculator,
            timer,
            interval,
            cash: meter.f64_gauge("cash").build(),
            position: meter.f64_gauge("position").build(),
            total_value: meter.f64_gauge("total_value").build(),
        }
    }

    /// Runs a loop.
    pub async fn run(&self) -> Result<(), Error> {
        info!("starting portfolio monitor");

        loop {
            self.report().await?;
            self.timer.sleep(self.interval).await;
        }
    }

    async fn report(&self) -> Result<(), Error> {
        let portfolio = self.broker.portfolio().await?;

        for (currency, &amount) in portfolio.cash() {
            self.cash.record(
                amount.try_into()?,
                &[KeyValue::new("currency", currency.to_string())],
            );
        }

        // TODO Cache contracts.
        let contracts = self
            .broker
            .list_contracts(&portfolio.positions().keys().copied().collect::<Vec<_>>())
            .await?
            .into_iter()
            .map(|contract| (contract.id(), contract))
            .collect::<HashMap<_, _>>();

        for (&contract_id, position) in portfolio.positions() {
            let contract = contracts
                .get(&contract_id)
                .ok_or_else(|| StoreError::new(format!("contract {contract_id} not found")))?;

            self.position.record(
                position.quantity().try_into()?,
                &[
                    KeyValue::new("contract_id", i64::from(contract_id.value())),
                    KeyValue::new("symbol", contract.symbol().to_owned()),
                    KeyValue::new("currency", contract.currency().to_string()),
                    KeyValue::new("exchange", contract.exchange().to_owned()),
                ],
            );
        }

        for (currency, amount) in self.total_value_calculator.total_values(&portfolio).await? {
            self.total_value.record(
                amount.try_into()?,
                &[KeyValue::new("currency", currency.to_string())],
            );
        }

        Ok(())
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
    use alloc::collections::{BTreeMap, BTreeSet};
    use chrono::Utc;
    use mafty::{
        ContractValue, Currency, Position, Tick, TickType, job::TransientJobProcessor,
        timer::StubTimer,
    };
    use rust_decimal::Decimal;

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

    async fn create_monitor(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
    ) -> (PortfolioMonitor, Arc<StubTimer>) {
        let database = create_test_database().await;
        let contract_store = Arc::new(TursoContractStore::new(database.clone()));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        let mut contract_ids = BTreeSet::new();
        for value in positions.keys() {
            contract_ids.insert(contract_store.create(value).await.unwrap().id());
        }

        let timer = Arc::new(StubTimer::new(vec![]));
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(cash, positions, vec![])),
                contract_store,
                price_tick_store.clone(),
                size_tick_store,
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

        for &contract_id in &contract_ids {
            price_tick_store
                .create(
                    contract_id,
                    &[Tick::new(
                        TickType::Last,
                        Decimal::new(15000, 2),
                        Utc::now(),
                    )],
                )
                .await
                .unwrap();
        }

        (
            PortfolioMonitor::new(
                broker,
                total_value_calculator,
                timer.clone(),
                Duration::from_secs(60),
                &opentelemetry::global::meter("hathaway"),
            ),
            timer,
        )
    }

    #[tokio::test]
    async fn record_cash_and_positions() {
        let (monitor, _) = create_monitor(sample_cash(), sample_positions()).await;

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn record_empty_portfolio() {
        let (monitor, _) = create_monitor(Default::default(), Default::default()).await;

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn record_multiple_currencies() {
        let (monitor, _) = create_monitor(
            [
                (Currency::Usd, Decimal::new(100_000_00, 2)),
                (Currency::Jpy, Decimal::new(10_000_000, 0)),
            ]
            .into(),
            Default::default(),
        )
        .await;

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn record_multiple_positions() {
        let (monitor, _) = create_monitor(
            sample_cash(),
            [
                (
                    ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
                    Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                ),
                (
                    ContractValue::new("MSFT".into(), Currency::Usd, "SMART".into()),
                    Position::new(Decimal::new(20, 0), Decimal::new(30000, 2)),
                ),
            ]
            .into(),
        )
        .await;

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn sleep_for_configured_interval() {
        let (monitor, timer) = create_monitor(sample_cash(), sample_positions()).await;

        monitor.report().await.unwrap();
        monitor.timer.sleep(monitor.interval).await;

        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(60)]);
    }
}
