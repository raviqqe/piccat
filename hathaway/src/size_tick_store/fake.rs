//! A fake size tick store for testing.

use super::SizeTickStore;
use crate::{BrokerError, Tick};
use async_trait::async_trait;
use std::collections::HashMap;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct FakeSizeTickStore {
    ticks: Mutex<Vec<(String, Tick)>>,
}

impl FakeSizeTickStore {
    pub fn new(ticks: Vec<(String, Tick)>) -> Self {
        Self {
            ticks: Mutex::new(ticks),
        }
    }
}

#[async_trait]
impl SizeTickStore for FakeSizeTickStore {
    async fn create(&self, symbol: &str, tick: &Tick) -> Result<(), BrokerError> {
        self.ticks.lock().await.push((symbol.to_owned(), *tick));

        Ok(())
    }

    async fn latest(&self, symbols: &[String]) -> Result<HashMap<String, Vec<Tick>>, BrokerError> {
        let ticks = self.ticks.lock().await;
        let mut result = HashMap::new();

        for symbol in symbols {
            let mut latest = HashMap::new();

            for (stored_symbol, tick) in ticks.iter() {
                if stored_symbol == symbol {
                    latest
                        .entry(tick.r#type())
                        .and_modify(|existing: &mut Tick| {
                            if tick.time() > existing.time() {
                                *existing = *tick;
                            }
                        })
                        .or_insert(*tick);
                }
            }

            result.insert(symbol.clone(), latest.into_values().collect());
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TickType, TickValue};
    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;

    fn time(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }

    #[tokio::test]
    async fn create_and_get_latest() {
        let store = FakeSizeTickStore::new(vec![]);

        store
            .create(
                "AAPL",
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["AAPL"][0].r#type(), TickType::Volume);
    }

    #[tokio::test]
    async fn return_latest_tick_per_type() {
        let store = FakeSizeTickStore::new(vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            ),
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(2),
                ),
            ),
        ]);

        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["AAPL"][0].value().decimal(), Decimal::new(1000, 0));
    }

    #[tokio::test]
    async fn filter_by_symbol() {
        let store = FakeSizeTickStore::new(vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            ),
            (
                "GOOG".into(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(1),
                ),
            ),
        ]);

        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["AAPL"][0].value().decimal(), Decimal::new(500, 0));
    }

    #[tokio::test]
    async fn return_empty_for_unknown_symbol() {
        let store = FakeSizeTickStore::new(vec![]);
        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert!(result["AAPL"].is_empty());
    }

    #[tokio::test]
    async fn return_multiple_symbols() {
        let store = FakeSizeTickStore::new(vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            ),
            (
                "GOOG".into(),
                Tick::new(
                    TickType::Ask,
                    TickValue::Size(Decimal::new(100, 0)),
                    time(1),
                ),
            ),
        ]);

        let result = store.latest(&["AAPL".into(), "GOOG".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["GOOG"].len(), 1);
    }
}
