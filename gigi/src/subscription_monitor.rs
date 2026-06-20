//! A subscription monitor.

mod error;

pub use self::error::SubscriptionMonitorError;
use crate::{subscription::SubscriptionKind, subscription_store::SubscriptionStore};
use alloc::sync::Arc;
use core::time::Duration;
use mafty::Timer;
use opentelemetry::{
    KeyValue,
    metrics::{Gauge, Meter},
};
use tracing::info;

/// A subscription monitor.
pub struct SubscriptionMonitor {
    subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
    timer: Arc<dyn Timer + Send + Sync>,
    interval: Duration,
    subscriptions: Gauge<u64>,
}

impl SubscriptionMonitor {
    /// Creates a subscription monitor.
    pub fn new(
        subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
        timer: Arc<dyn Timer + Send + Sync>,
        interval: Duration,
        meter: &Meter,
    ) -> Self {
        Self {
            subscription_store,
            timer,
            interval,
            subscriptions: meter.u64_gauge("subscriptions").build(),
        }
    }

    /// Runs a loop.
    pub async fn run(&self) -> Result<(), SubscriptionMonitorError> {
        info!("starting subscription monitor");

        loop {
            self.report().await?;
            self.timer.sleep(self.interval).await;
        }
    }

    async fn report(&self) -> Result<(), SubscriptionMonitorError> {
        for kind in SubscriptionKind::ALL {
            self.subscriptions.record(
                self.subscription_store.count(kind).await?,
                &[KeyValue::new("kind", kind.to_string())],
            );
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoSubscriptionStore, contract_store::ContractStore,
        store::turso::create_test_database, subscription::Subscription,
    };
    use chrono::{DateTime, Utc};
    use mafty::{ContractId, ContractValue, Currency, StubTimer};
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    use turso::Database;

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn meter_provider() -> (SdkMeterProvider, InMemoryMetricExporter) {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();

        (provider, exporter)
    }

    async fn create_contract(contract_store: &TursoContractStore, symbol: &str) -> ContractId {
        contract_store
            .create(&ContractValue::new(
                symbol.into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap()
            .id()
    }

    async fn report(
        subscriptions: &[(ContractId, SubscriptionKind)],
        database: Database,
    ) -> InMemoryMetricExporter {
        let store = Arc::new(TursoSubscriptionStore::new(database));

        for &(contract_id, kind) in subscriptions {
            store
                .create(&Subscription::new(contract_id, kind, sample_time()))
                .await
                .unwrap();
        }

        let (provider, exporter) = meter_provider();

        SubscriptionMonitor::new(
            store,
            Arc::new(StubTimer::new(vec![])),
            Duration::from_secs(60),
            &provider.meter("gigi"),
        )
        .report()
        .await
        .unwrap();

        provider.force_flush().unwrap();

        exporter
    }

    fn count(exporter: &InMemoryMetricExporter, kind: SubscriptionKind) -> Option<u64> {
        exporter
            .get_finished_metrics()
            .unwrap()
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == "subscriptions")
            .and_then(|metric| match metric.data() {
                AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
                    .data_points()
                    .find(|point| {
                        point
                            .attributes()
                            .any(|attribute| attribute == &KeyValue::new("kind", kind.to_string()))
                    })
                    .map(|point| point.value()),
                _ => None,
            })
    }

    #[tokio::test]
    async fn record_zero_without_subscriptions() {
        let exporter = report(&[], create_test_database().await).await;

        for kind in SubscriptionKind::ALL {
            assert_eq!(count(&exporter, kind), Some(0));
        }
    }

    #[tokio::test]
    async fn record_counts_per_kind() {
        let database = create_test_database().await;
        let contract_store = TursoContractStore::new(database.clone());
        let apple = create_contract(&contract_store, "AAPL").await;
        let micro = create_contract(&contract_store, "MSFT").await;

        let exporter = report(
            &[
                (apple, SubscriptionKind::MarketData),
                (apple, SubscriptionKind::MarketDepth),
                (apple, SubscriptionKind::ContractNews),
                (micro, SubscriptionKind::MarketData),
            ],
            database,
        )
        .await;

        assert_eq!(count(&exporter, SubscriptionKind::MarketData), Some(2));
        assert_eq!(count(&exporter, SubscriptionKind::MarketDepth), Some(1));
        assert_eq!(count(&exporter, SubscriptionKind::ContractNews), Some(1));
    }

    #[tokio::test]
    async fn sleep_for_configured_interval() {
        let timer = Arc::new(StubTimer::new(vec![]));
        let (provider, _exporter) = meter_provider();
        let monitor = SubscriptionMonitor::new(
            Arc::new(TursoSubscriptionStore::new(create_test_database().await)),
            timer.clone(),
            Duration::from_secs(60),
            &provider.meter("gigi"),
        );

        monitor.report().await.unwrap();
        monitor.timer.sleep(monitor.interval).await;

        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(60)]);
    }
}
