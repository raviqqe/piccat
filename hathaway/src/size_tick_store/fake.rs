//! A fake size tick store for testing.

use super::SizeTickStore;
use crate::{ContractId, Tick, trade_store::StoreError};
use alloc::collections::BTreeSet;
use async_trait::async_trait;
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
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<HashMap<ContractId, Vec<Tick>>, StoreError> {
        let ticks = self.ticks.lock().await;
        let mut result = HashMap::new();

        for &contract_id in contract_ids {
            let mut latest = HashMap::new();

            for &(stored_id, tick) in ticks.iter() {
                if stored_id == contract_id {
                    latest
                        .entry(tick.r#type())
                        .and_modify(|existing: &mut Tick| {
                            if tick.time() > existing.time() {
                                *existing = tick;
                            }
                        })
                        .or_insert(tick);
                }
            }

            result.insert(contract_id, latest.into_values().collect());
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

        let result = store.latest(&[contract_id()].into()).await.unwrap();

        assert_eq!(result[&contract_id()].len(), 1);
        assert_eq!(result[&contract_id()][0].r#type(), TickType::Volume);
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

        let result = store.latest(&[id].into()).await.unwrap();

        assert_eq!(result[&id].len(), 1);
        assert_eq!(result[&id][0].value().decimal(), Decimal::new(1000, 0));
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

        let result = store.latest(&[contract_id()].into()).await.unwrap();

        assert_eq!(result[&contract_id()].len(), 1);
        assert_eq!(
            result[&contract_id()][0].value().decimal(),
            Decimal::new(500, 0),
        );
    }

    #[tokio::test]
    async fn return_empty_for_unknown_contract() {
        let store = FakeSizeTickStore::new(vec![]);
        let result = store.latest(&[contract_id()].into()).await.unwrap();

        assert!(result[&contract_id()].is_empty());
    }

    #[tokio::test]
    async fn return_multiple_contracts() {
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
                    TickType::Ask,
                    TickValue::Size(Decimal::new(100, 0)),
                    time(1),
                ),
            ),
        ]);

        let result = store
            .latest(&[contract_id(), other_contract_id()].into())
            .await
            .unwrap();

        assert_eq!(result[&contract_id()].len(), 1);
        assert_eq!(result[&other_contract_id()].len(), 1);
    }
}
