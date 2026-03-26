//! A fake price tick store for testing.

use super::PriceTickStore;
use crate::{BrokerError, Tick};
use async_trait::async_trait;
use std::collections::HashMap;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct FakePriceTickStore {
    ticks: Mutex<Vec<(String, Tick)>>,
}

impl FakePriceTickStore {
    pub fn new(ticks: Vec<(String, Tick)>) -> Self {
        Self {
            ticks: Mutex::new(ticks),
        }
    }
}

#[async_trait]
impl PriceTickStore for FakePriceTickStore {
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
        let store = FakePriceTickStore::new(vec![]);

        store
            .create(
                "AAPL",
                &Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(150, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["AAPL"][0].r#type(), TickType::Close);
    }

    #[tokio::test]
    async fn return_latest_tick_per_type() {
        let store = FakePriceTickStore::new(vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(100, 0)),
                    time(1),
                ),
            ),
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(200, 0)),
                    time(2),
                ),
            ),
        ]);

        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["AAPL"][0].value().decimal(), Decimal::new(200, 0));
    }

    #[tokio::test]
    async fn filter_by_symbol() {
        let store = FakePriceTickStore::new(vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(150, 0)),
                    time(1),
                ),
            ),
            (
                "GOOG".into(),
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(200, 0)),
                    time(1),
                ),
            ),
        ]);

        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["AAPL"][0].value().decimal(), Decimal::new(150, 0));
    }

    #[tokio::test]
    async fn return_empty_for_unknown_symbol() {
        let store = FakePriceTickStore::new(vec![]);
        let result = store.latest(&["AAPL".into()]).await.unwrap();

        assert!(result["AAPL"].is_empty());
    }

    #[tokio::test]
    async fn return_multiple_symbols() {
        let store = FakePriceTickStore::new(vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(150, 0)),
                    time(1),
                ),
            ),
            (
                "GOOG".into(),
                Tick::new(
                    TickType::Open,
                    TickValue::Price(Decimal::new(200, 0)),
                    time(1),
                ),
            ),
        ]);

        let result = store.latest(&["AAPL".into(), "GOOG".into()]).await.unwrap();

        assert_eq!(result["AAPL"].len(), 1);
        assert_eq!(result["GOOG"].len(), 1);
    }
}
