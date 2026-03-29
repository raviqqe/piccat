//! A fake contract store for testing.

use super::ContractStore;
use crate::{Contract, trade_store::StoreError};
use async_trait::async_trait;
use tokio::sync::Mutex;
use uuid::Uuid;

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
    async fn create(&self, contract: &Contract) -> Result<(), StoreError> {
        self.contracts.lock().await.push(contract.clone());
        Ok(())
    }

    async fn get(&self, id: Uuid) -> Result<Contract, StoreError> {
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
        let contract = Contract::new("AAPL".into(), "USD".into(), "SMART".into());

        store.create(&contract).await.unwrap();

        assert_eq!(
            store.find("AAPL", "USD", "SMART").await.unwrap().unwrap(),
            contract,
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
        let usd = Contract::new("AAPL".into(), "USD".into(), "SMART".into());
        let eur = Contract::new("AAPL".into(), "EUR".into(), "SMART".into());

        store.create(&usd).await.unwrap();
        store.create(&eur).await.unwrap();

        assert_eq!(
            store.find("AAPL", "USD", "SMART").await.unwrap().unwrap(),
            usd,
        );
        assert_eq!(
            store.find("AAPL", "EUR", "SMART").await.unwrap().unwrap(),
            eur,
        );
    }
}
