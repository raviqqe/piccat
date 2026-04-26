//! A portfolio monitor.

use crate::{
    Contract, ContractId, Currency, Error, Portfolio, StoreError, broker::Broker, timer::Timer,
};
use alloc::{collections::BTreeMap, sync::Arc};
use core::time::Duration;
use opentelemetry::{
    KeyValue,
    metrics::{Gauge, Meter},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use std::collections::HashMap;
use tracing::info;

/// A portfolio monitor.
pub struct PortfolioMonitor {
    broker: Arc<Broker>,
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
        timer: Arc<dyn Timer + Send + Sync>,
        interval: Duration,
        meter: &Meter,
    ) -> Self {
        Self {
            broker,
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

        self.broker
            .subscribe_contracts(
                &self
                    .broker
                    .portfolio()
                    .await?
                    .positions()
                    .keys()
                    .copied()
                    .collect(),
            )
            .await?;

        loop {
            self.record().await?;
            self.timer.sleep(self.interval).await;
        }
    }

    async fn record(&self) -> Result<(), Error> {
        let portfolio = self.broker.portfolio().await?;

        for (currency, &amount) in portfolio.cash() {
            self.cash.record(
                // TODO Use `.try_into()`.
                amount.to_f64().ok_or(Error::DecimalConversion(amount))?,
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
                position
                    .quantity()
                    .to_f64()
                    .ok_or(Error::DecimalConversion(position.quantity()))?,
                &[
                    KeyValue::new("contract_id", i64::from(contract_id.value())),
                    KeyValue::new("symbol", contract.symbol().to_owned()),
                    KeyValue::new("currency", contract.currency().to_string()),
                    KeyValue::new("exchange", contract.exchange().to_owned()),
                ],
            );
        }

        for (currency, amount) in self.total_values(&portfolio, &contracts).await? {
            self.total_value.record(
                amount.to_f64().ok_or(Error::DecimalConversion(amount))?,
                &[KeyValue::new("currency", currency.to_string())],
            );
        }

        Ok(())
    }

    async fn total_values(
        &self,
        portfolio: &Portfolio,
        contracts: &HashMap<ContractId, Contract>,
    ) -> Result<BTreeMap<Currency, Decimal>, Error> {
        let mut prices = HashMap::new();

        for &contract_id in portfolio.positions().keys() {
            let data = self.broker.market_data(contract_id).await?;

            if let Some(price) = data.last().or(data.close()) {
                prices.insert(contract_id, price);
            }
        }

        Ok(portfolio.total_value(
            &contracts
                .iter()
                .map(|(&contract_id, contract)| (contract_id, contract.currency()))
                .collect(),
            &prices,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ContractStore, ContractValue, Currency, Position, PriceTickStore, Tick, TickType,
        TursoContractStore, TursoPriceTickStore, TursoSizeTickStore,
        broker_client::StubBrokerClient, job_processor::JobProcessor,
        store::turso::create_test_database, timer::StubTimer,
    };
    use alloc::collections::{BTreeMap, BTreeSet};
    use chrono::Utc;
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
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database));

        let mut contract_ids = BTreeSet::new();
        for value in positions.keys() {
            contract_ids.insert(contract_store.create(value).await.unwrap().id());
        }

        let timer = Arc::new(StubTimer::new(vec![]));
        let broker = Arc::new(Broker::new(
            Arc::new(StubBrokerClient::new(cash, positions, vec![])),
            contract_store,
            price_tick_store.clone(),
            size_tick_store,
            Arc::new(JobProcessor::new()),
        ));

        broker.subscribe_contracts(&contract_ids).await.unwrap();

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

        monitor.record().await.unwrap();
    }

    #[tokio::test]
    async fn record_empty_portfolio() {
        let (monitor, _) = create_monitor(Default::default(), Default::default()).await;

        monitor.record().await.unwrap();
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

        monitor.record().await.unwrap();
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

        monitor.record().await.unwrap();
    }

    #[tokio::test]
    async fn sleep_for_configured_interval() {
        let (monitor, timer) = create_monitor(sample_cash(), sample_positions()).await;

        monitor.record().await.unwrap();
        monitor.timer.sleep(monitor.interval).await;

        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(60)]);
    }
}
