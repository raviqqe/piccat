//! A portfolio monitor.

use crate::{Error, TotalValueCalculator};
use alloc::sync::Arc;
use core::time::Duration;
use opentelemetry::{
    KeyValue,
    metrics::{Gauge, Meter},
};
use piccat::BrokerClient;
use piccat_core::{StoreError, Timer};
use std::collections::HashMap;
use tracing::info;

/// A portfolio monitor.
pub struct PortfolioMonitor {
    broker: Arc<dyn BrokerClient + Send + Sync>,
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
        broker: Arc<dyn BrokerClient + Send + Sync>,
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
    use alloc::collections::BTreeMap;
    use jiff::Timestamp;
    use piccat::StubBrokerClient;
    use piccat_core::{Contract, ContractId, Currency, MarketData, Portfolio, Position, StubTimer};
    use rust_decimal::Decimal;

    const AAPL_ID: ContractId = ContractId::new(1);
    const MSFT_ID: ContractId = ContractId::new(2);

    fn aapl_contract() -> Contract {
        Contract::restore(AAPL_ID, "AAPL".into(), Currency::Usd, "SMART".into())
    }

    fn msft_contract() -> Contract {
        Contract::restore(MSFT_ID, "MSFT".into(), Currency::Usd, "SMART".into())
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_positions() -> BTreeMap<ContractId, Position> {
        [(
            AAPL_ID,
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    fn create_monitor(
        portfolio: Portfolio,
        contracts: Vec<Contract>,
    ) -> (PortfolioMonitor, Arc<StubTimer>) {
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(
            portfolio.positions().keys().fold(
                StubBrokerClient::new()
                    .with_portfolio(portfolio.clone())
                    .with_contracts(contracts),
                |stub, &id| stub.with_market_data(id, MarketData::new(id, Timestamp::now())),
            ),
        );
        let timer = Arc::new(StubTimer::new(vec![]));

        (
            PortfolioMonitor::new(
                broker.clone(),
                Arc::new(TotalValueCalculator::new(broker)),
                timer.clone(),
                Duration::from_secs(60),
                &opentelemetry::global::meter("piccat-agent"),
            ),
            timer,
        )
    }

    #[tokio::test]
    async fn record_cash_and_positions() {
        let (monitor, _) = create_monitor(
            Portfolio::new(sample_cash(), sample_positions()),
            vec![aapl_contract()],
        );

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn record_empty_portfolio() {
        let (monitor, _) = create_monitor(
            Portfolio::new(Default::default(), Default::default()),
            vec![],
        );

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn record_multiple_currencies() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let (monitor, _) = create_monitor(
            Portfolio::new(
                [
                    (Currency::Usd, Decimal::new(100_000_00, 2)),
                    (Currency::Jpy, Decimal::new(10_000_000, 0)),
                ]
                .into(),
                Default::default(),
            ),
            vec![],
        );

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn record_multiple_positions() {
        let (monitor, _) = create_monitor(
            Portfolio::new(
                sample_cash(),
                [
                    (
                        AAPL_ID,
                        Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                    ),
                    (
                        MSFT_ID,
                        Position::new(Decimal::new(20, 0), Decimal::new(30000, 2)),
                    ),
                ]
                .into(),
            ),
            vec![aapl_contract(), msft_contract()],
        );

        monitor.report().await.unwrap();
    }

    #[tokio::test]
    async fn sleep_for_configured_interval() {
        let (monitor, timer) = create_monitor(
            Portfolio::new(sample_cash(), sample_positions()),
            vec![aapl_contract()],
        );

        monitor.report().await.unwrap();
        monitor.timer.sleep(monitor.interval).await;

        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(60)]);
    }
}
