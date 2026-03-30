//! A fake contract store for testing.

use super::ContractStore;
use crate::{Contract, ContractId, ContractValue, trade_store::StoreError};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct FakeContractStore {
    contracts: Mutex<Vec<Contract>>,
}

impl FakeContractStore {
    pub fn new(contracts: Vec<Contract>) -> Self {
        Self {
            contracts: Mutex::new(contracts),
        }
    }
}

#[async_trait]
impl ContractStore for FakeContractStore {
    async fn create(&self, value: &ContractValue) -> Result<Contract, StoreError> {
        let mut contracts = self.contracts.lock().await;
        let created = Contract::restore(
            ContractId::new(contracts.len() as u32 + 1),
            value.symbol().into(),
            value.currency().into(),
            value.exchange().into(),
        );
        contracts.push(created.clone());
        Ok(created)
    }

    async fn get(&self, id: ContractId) -> Result<Contract, StoreError> {
        self.contracts
            .lock()
            .await
            .iter()
            .find(|contract| contract.id() == id)
            .cloned()
            .ok_or_else(|| StoreError::new(format!("contract {id} not found")))
    }

    async fn find(
        &self,
        symbol: &str,
        currency: &str,
        exchange: &str,
    ) -> Result<Option<Contract>, StoreError> {
        Ok(self
            .contracts
            .lock()
            .await
            .iter()
            .find(|contract| {
                contract.symbol() == symbol
                    && contract.currency() == currency
                    && contract.exchange() == exchange
            })
            .cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_and_find() {
        let store = FakeContractStore::new(vec![]);
        let value = ContractValue::new("AAPL".into(), "USD".into(), "SMART".into());

        store.create(&value).await.unwrap();

        assert_eq!(
            store.find("AAPL", "USD", "SMART").await.unwrap().unwrap(),
            Contract::restore(
                ContractId::new(1),
                "AAPL".into(),
                "USD".into(),
                "SMART".into()
            ),
        );
    }

    #[tokio::test]
    async fn return_none_for_unknown() {
        let store = FakeContractStore::new(vec![]);

        assert!(store.find("AAPL", "USD", "SMART").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn distinguish_by_currency() {
        let store = FakeContractStore::new(vec![]);
        let usd = ContractValue::new("AAPL".into(), "USD".into(), "SMART".into());
        let eur = ContractValue::new("AAPL".into(), "EUR".into(), "SMART".into());

        store.create(&usd).await.unwrap();
        store.create(&eur).await.unwrap();

        assert_eq!(
            store.find("AAPL", "USD", "SMART").await.unwrap().unwrap(),
            Contract::restore(
                ContractId::new(1),
                "AAPL".into(),
                "USD".into(),
                "SMART".into()
            ),
        );
        assert_eq!(
            store.find("AAPL", "EUR", "SMART").await.unwrap().unwrap(),
            Contract::restore(
                ContractId::new(2),
                "AAPL".into(),
                "EUR".into(),
                "SMART".into()
            ),
        );
    }
}
