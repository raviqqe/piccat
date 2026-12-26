//! A bar calculator.

mod error;

pub use self::error::BarCalculatorError;
use crate::{bar_builder::BarBuilder, bar_store::BarStore};
use alloc::{collections::BTreeMap, sync::Arc};
use jiff::Timestamp;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use piccat_core::{BarInterval, ContractId, Tick, TickSet, TickType};
use scc::{HashMap, hash_map::Entry};
use std::time::Instant;

struct Metrics {
    bars: Counter<u64>,
    duration: Histogram<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            bars: meter
                .u64_counter("bars")
                .with_description("Number of created bars.")
                .build(),
            duration: meter
                .f64_histogram("bar.processing.duration")
                .with_unit("s")
                .with_description("Duration of bar processing.")
                .build(),
        }
    }
}

/// A bar calculator.
pub struct BarCalculator {
    bar_store: Arc<dyn BarStore + Send + Sync>,
    metrics: Metrics,
    builders: HashMap<ContractId, Vec<BarBuilder>>,
}

impl BarCalculator {
    /// Creates a calculator.
    pub fn new(bar_store: Arc<dyn BarStore + Send + Sync>, meter: &Meter) -> Self {
        Self {
            bar_store,
            metrics: Metrics::new(meter),
            builders: Default::default(),
        }
    }

    /// Resets bar states of a contract.
    pub async fn reset(&self, contract_id: ContractId) {
        self.builders.remove_async(&contract_id).await;
    }

    /// Updates bars for a contract and returns whether it created any bars.
    pub async fn update(
        &self,
        contract_id: ContractId,
        ticks: &TickSet,
    ) -> Result<bool, BarCalculatorError> {
        let start = Instant::now();
        let mut bars = vec![];
        let last_sizes = last_sizes_by_time(ticks.sizes());

        // TODO Build bars from every trade rather than sampled last trades.
        for tick in ticks.prices() {
            if tick.r#type() == TickType::Last
                && let Some(&size) = last_sizes.get(&tick.time())
            {
                bars.extend(
                    match self.builders.entry_async(contract_id).await {
                        Entry::Occupied(entry) => entry,
                        Entry::Vacant(entry) => entry.insert_entry(
                            BarInterval::ALL
                                .into_iter()
                                .map(|interval| BarBuilder::new(interval.into()))
                                .collect::<Result<_, _>>()?,
                        ),
                    }
                    .get_mut()
                    .iter_mut()
                    .map(|builder| builder.update(tick.value(), size, tick.time()))
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .flatten(),
                );
            }
        }

        if !bars.is_empty() {
            self.bar_store.create(contract_id, &bars).await?;
        }

        for bar in &bars {
            self.metrics.bars.add(
                1,
                &[KeyValue::new("interval", bar.interval().as_secs_f64())],
            );
        }

        self.metrics
            .duration
            .record(start.elapsed().as_secs_f64(), &[]);

        Ok(!bars.is_empty())
    }
}

fn last_sizes_by_time(sizes: &[Tick<u64>]) -> BTreeMap<Timestamp, u64> {
    sizes
        .iter()
        .filter(|tick| tick.r#type() == TickType::Last)
        .map(|tick| (tick.time(), tick.value()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bar_builder::BarBuilderError,
        test::{counter_value, histogram_count, meter_provider, trade},
    };
    use async_trait::async_trait;
    use core::time::Duration;
    use jiff::{civil::datetime, tz::Offset};
    use opentelemetry::metrics::MeterProvider;
    use piccat_core::{Bar, store::StoreError};
    use rust_decimal::Decimal;
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingBarStore {
        batches: Mutex<Vec<(ContractId, Vec<Bar>)>>,
    }

    impl RecordingBarStore {
        fn bars(&self) -> Vec<Bar> {
            self.batches
                .lock()
                .unwrap()
                .iter()
                .flat_map(|(_, bars)| bars)
                .copied()
                .collect()
        }

        fn contract_bars(&self, contract_id: ContractId) -> Vec<Bar> {
            self.batches
                .lock()
                .unwrap()
                .iter()
                .filter(|(id, _)| *id == contract_id)
                .flat_map(|(_, bars)| bars)
                .copied()
                .collect()
        }
    }

    #[async_trait]
    impl BarStore for RecordingBarStore {
        async fn create(&self, contract_id: ContractId, bars: &[Bar]) -> Result<(), StoreError> {
            self.batches
                .lock()
                .unwrap()
                .push((contract_id, bars.to_vec()));

            Ok(())
        }

        async fn latest(
            &self,
            _contract_id: ContractId,
            _interval: Duration,
            _since: Option<Timestamp>,
        ) -> Result<Option<Bar>, StoreError> {
            Ok(None)
        }

        async fn history(
            &self,
            _contract_id: ContractId,
            _interval: Duration,
            _since: Timestamp,
        ) -> Result<Vec<Bar>, StoreError> {
            Ok(vec![])
        }
    }

    fn time(hour: i8, minute: i8, second: i8) -> Timestamp {
        Offset::UTC
            .to_timestamp(datetime(2026, 5, 21, hour, minute, second, 0))
            .unwrap()
    }

    fn last_price(value: i64, time: Timestamp) -> Tick<Decimal> {
        Tick::new(TickType::Last, Decimal::new(value, 0), time)
    }

    fn last_size(value: u64, time: Timestamp) -> Tick<u64> {
        Tick::new(TickType::Last, value, time)
    }

    async fn record(ticks: &TickSet) -> Vec<Bar> {
        let store = Arc::new(RecordingBarStore::default());
        let calculator = BarCalculator::new(store.clone(), &opentelemetry::global::meter("piccat"));

        calculator.update(ContractId::new(1), ticks).await.unwrap();

        store.bars()
    }

    #[tokio::test]
    async fn record_no_bars_within_single_bucket() {
        assert!(
            record(&TickSet::new(
                vec![
                    last_price(100, time(14, 37, 0)),
                    last_price(110, time(14, 37, 30)),
                ],
                vec![
                    last_size(5, time(14, 37, 0)),
                    last_size(3, time(14, 37, 30))
                ],
            ))
            .await
            .is_empty(),
        );
    }

    #[tokio::test]
    async fn record_bars_for_every_interval() {
        let bars = record(&TickSet::new(
            vec![
                last_price(100, time(15, 59, 0)),
                last_price(110, time(16, 1, 0)),
            ],
            vec![last_size(5, time(15, 59, 0)), last_size(3, time(16, 1, 0))],
        ))
        .await;

        let count = |interval| bars.iter().filter(|bar| bar.interval() == interval).count();

        assert_eq!(count(Duration::from_mins(1)), 2);
        assert_eq!(count(Duration::from_mins(5)), 1);
        assert_eq!(count(Duration::from_mins(15)), 1);
        assert_eq!(count(Duration::from_mins(30)), 1);
        assert_eq!(count(Duration::from_hours(1)), 1);
        assert_eq!(count(Duration::from_hours(4)), 1);
        assert_eq!(count(Duration::from_hours(24)), 0);
    }

    #[tokio::test]
    async fn record_bars_across_updates() {
        let store = Arc::new(RecordingBarStore::default());
        let calculator = BarCalculator::new(store.clone(), &opentelemetry::global::meter("piccat"));

        calculator
            .update(
                ContractId::new(1),
                &TickSet::new(
                    vec![last_price(100, time(14, 59, 0))],
                    vec![last_size(5, time(14, 59, 0))],
                ),
            )
            .await
            .unwrap();
        calculator
            .update(
                ContractId::new(1),
                &TickSet::new(
                    vec![last_price(110, time(15, 1, 0))],
                    vec![last_size(3, time(15, 1, 0))],
                ),
            )
            .await
            .unwrap();

        assert!(!store.bars().is_empty());
    }

    #[tokio::test]
    async fn report_bar_creation() {
        let calculator = BarCalculator::new(
            Arc::new(RecordingBarStore::default()),
            &opentelemetry::global::meter("piccat"),
        );

        for (time, created) in [
            (time(14, 59, 0), false),
            (time(14, 59, 30), false),
            (time(15, 0, 0), true),
        ] {
            assert_eq!(
                calculator
                    .update(ContractId::new(1), &trade(time))
                    .await
                    .unwrap(),
                created,
            );
        }
    }

    #[tokio::test]
    async fn record_bars_for_empty_buckets_at_once() {
        let store = Arc::new(RecordingBarStore::default());
        let calculator = BarCalculator::new(store.clone(), &opentelemetry::global::meter("piccat"));

        for time in [time(14, 0, 0), time(14, 10, 0)] {
            calculator
                .update(ContractId::new(1), &trade(time))
                .await
                .unwrap();
        }

        assert_eq!(store.batches.lock().unwrap().len(), 1);
        assert_eq!(
            store
                .bars()
                .iter()
                .filter(|bar| bar.interval() == Duration::from_mins(1))
                .count(),
            10,
        );
    }

    #[tokio::test]
    async fn record_bars_independently_per_contract() {
        let store = Arc::new(RecordingBarStore::default());
        let calculator = BarCalculator::new(store.clone(), &opentelemetry::global::meter("piccat"));
        let ticks = TickSet::new(
            vec![
                last_price(100, time(14, 59, 0)),
                last_price(110, time(15, 1, 0)),
            ],
            vec![last_size(5, time(14, 59, 0)), last_size(3, time(15, 1, 0))],
        );

        calculator.update(ContractId::new(1), &ticks).await.unwrap();
        calculator.update(ContractId::new(2), &ticks).await.unwrap();

        assert!(!store.contract_bars(ContractId::new(1)).is_empty());
        assert_eq!(
            store.contract_bars(ContractId::new(1)),
            store.contract_bars(ContractId::new(2)),
        );
    }

    #[tokio::test]
    async fn reset_bar_states_of_contract() {
        let store = Arc::new(RecordingBarStore::default());
        let calculator = BarCalculator::new(store.clone(), &opentelemetry::global::meter("piccat"));

        calculator
            .update(
                ContractId::new(1),
                &TickSet::new(
                    vec![last_price(100, time(15, 1, 0))],
                    vec![last_size(5, time(15, 1, 0))],
                ),
            )
            .await
            .unwrap();

        calculator.reset(ContractId::new(1)).await;

        calculator
            .update(
                ContractId::new(1),
                &TickSet::new(
                    vec![last_price(100, time(14, 59, 0))],
                    vec![last_size(5, time(14, 59, 0))],
                ),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn skip_price_tick_without_matching_size() {
        assert!(
            record(&TickSet::new(
                vec![
                    last_price(100, time(14, 59, 0)),
                    last_price(110, time(15, 1, 0)),
                ],
                vec![last_size(5, time(14, 59, 0))],
            ))
            .await
            .is_empty(),
        );
    }

    #[tokio::test]
    async fn skip_non_last_price_tick() {
        assert!(
            record(&TickSet::new(
                vec![
                    last_price(100, time(14, 59, 0)),
                    Tick::new(TickType::Bid, Decimal::new(110, 0), time(15, 1, 0)),
                ],
                vec![last_size(5, time(14, 59, 0)), last_size(3, time(15, 1, 0))],
            ))
            .await
            .is_empty(),
        );
    }

    #[tokio::test]
    async fn reject_out_of_order_trade() {
        let calculator = BarCalculator::new(
            Arc::new(RecordingBarStore::default()),
            &opentelemetry::global::meter("piccat"),
        );

        assert_eq!(
            calculator
                .update(
                    ContractId::new(1),
                    &TickSet::new(
                        vec![
                            last_price(100, time(14, 38, 0)),
                            last_price(110, time(14, 37, 0)),
                        ],
                        vec![last_size(5, time(14, 38, 0)), last_size(3, time(14, 37, 0))],
                    )
                )
                .await
                .unwrap_err(),
            BarCalculatorError::Builder(BarBuilderError::OutOfOrder(time(14, 37, 0))),
        );
    }

    mod metrics {
        use super::*;

        #[tokio::test]
        async fn count_bars_per_interval() {
            let (provider, exporter) = meter_provider();

            BarCalculator::new(
                Arc::new(RecordingBarStore::default()),
                &provider.meter("piccat"),
            )
            .update(
                ContractId::new(1),
                &TickSet::new(
                    vec![
                        last_price(100, time(15, 59, 0)),
                        last_price(110, time(16, 1, 0)),
                    ],
                    vec![last_size(5, time(15, 59, 0)), last_size(3, time(16, 1, 0))],
                ),
            )
            .await
            .unwrap();
            provider.force_flush().unwrap();

            for (interval, count) in [
                (Duration::from_mins(1), Some(2)),
                (Duration::from_mins(5), Some(1)),
                (Duration::from_mins(15), Some(1)),
                (Duration::from_mins(30), Some(1)),
                (Duration::from_hours(1), Some(1)),
                (Duration::from_hours(4), Some(1)),
                (Duration::from_hours(24), None),
            ] {
                assert_eq!(
                    counter_value(
                        &exporter,
                        "bars",
                        &[KeyValue::new("interval", interval.as_secs_f64())],
                    ),
                    count,
                    "{interval:?}",
                );
            }
        }

        #[tokio::test]
        async fn record_processing_duration_per_update() {
            let (provider, exporter) = meter_provider();
            let calculator = BarCalculator::new(
                Arc::new(RecordingBarStore::default()),
                &provider.meter("piccat"),
            );

            calculator
                .update(ContractId::new(1), &TickSet::new(vec![], vec![]))
                .await
                .unwrap();
            calculator
                .update(
                    ContractId::new(1),
                    &TickSet::new(
                        vec![last_price(100, time(14, 59, 0))],
                        vec![last_size(5, time(14, 59, 0))],
                    ),
                )
                .await
                .unwrap();
            provider.force_flush().unwrap();

            assert_eq!(
                histogram_count(&exporter, "bar.processing.duration"),
                Some(2)
            );
        }
    }
}
