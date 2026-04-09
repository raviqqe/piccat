//! A fake size tick store for testing.

use super::SizeTickStore;
use crate::{ContractId, Tick, store::StoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct FakeSizeTickStore {
    ticks: Mutex<Vec<(ContractId, Tick)>>,
}

impl FakeSizeTickStore {
    pub fn new(ticks: Vec<(ContractId, Tick)>) -> Self {
        Self {
            ticks: Mutex::new(ticks),
        }
    }
}

#[async_trait]
impl SizeTickStore for FakeSizeTickStore {
    async fn create(&self, contract_id: ContractId, tick: &Tick) -> Result<(), StoreError> {
        self.ticks.lock().await.push((contract_id, *tick));

        Ok(())
    }

    async fn latest(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<Tick>, StoreError> {
        let mut latest = HashMap::<_, Tick>::new();

        for &(stored_id, tick) in self.ticks.lock().await.iter() {
            if stored_id == contract_id && tick.time() >= since {
                latest
                    .entry(tick.r#type())
                    .and_modify(|existing| {
                        if tick.time() > existing.time() {
                            *existing = tick;
                        }
                    })
                    .or_insert(tick);
            }
        }

        Ok(latest.into_values().collect())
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

    fn contract_id() -> ContractId {
        ContractId::new(1)
    }

    fn other_contract_id() -> ContractId {
        ContractId::new(2)
    }

    #[tokio::test]
    async fn create_and_get_latest() {
        let store = FakeSizeTickStore::new(vec![]);

        store
            .create(
                contract_id(),
                &Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(1),
                ),
            )
            .await
            .unwrap();

        let result = store
            .latest(contract_id(), DateTime::<Utc>::MIN_UTC)
            .await
            .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].r#type(), TickType::Volume);
    }

    #[tokio::test]
    async fn return_latest_tick_per_type() {
        let id = contract_id();
        let store = FakeSizeTickStore::new(vec![
            (
                id,
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(2),
                ),
            ),
        ]);

        let result = store.latest(id, DateTime::<Utc>::MIN_UTC).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value().decimal(), Decimal::new(1000, 0));
    }

    #[tokio::test]
    async fn filter_by_contract() {
        let store = FakeSizeTickStore::new(vec![
            (
                contract_id(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            ),
            (
                other_contract_id(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(1),
                ),
            ),
        ]);

        let result = store
            .latest(contract_id(), DateTime::<Utc>::MIN_UTC)
            .await
            .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value().decimal(), Decimal::new(500, 0));
    }

    #[tokio::test]
    async fn return_empty_for_unknown_contract() {
        let store = FakeSizeTickStore::new(vec![]);
        let result = store
            .latest(contract_id(), DateTime::<Utc>::MIN_UTC)
            .await
            .unwrap();

        assert!(result.is_empty());
    }

    #[tokio::test]
    async fn exclude_ticks_before_since() {
        let id = contract_id();
        let store = FakeSizeTickStore::new(vec![
            (
                id,
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(500, 0)),
                    time(1),
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1000, 0)),
                    time(3),
                ),
            ),
        ]);

        let result = store.latest(id, time(2)).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value().decimal(), Decimal::new(1000, 0));
    }
}
