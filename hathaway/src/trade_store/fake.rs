//! A fake trade store for testing.

use super::StoreError;
use crate::{Order, TradeDecision, trade_store::TradeStore};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug)]
pub struct FakeTradeStore {
    orders: Mutex<Vec<Order>>,
    decisions: Mutex<Vec<TradeDecision>>,
}

impl FakeTradeStore {
    pub fn new() -> Self {
        Self {
            orders: Mutex::new(vec![]),
            decisions: Mutex::new(vec![]),
        }
    }

    pub async fn recorded_orders(&self) -> Vec<Order> {
        self.orders.lock().await.clone()
    }

    pub async fn recorded_decisions(&self) -> Vec<TradeDecision> {
        self.decisions.lock().await.clone()
    }
}

#[async_trait]
impl TradeStore for FakeTradeStore {
    async fn create_order(&self, order: &Order) -> Result<Uuid, StoreError> {
        self.orders.lock().await.push(order.clone());
        Ok(order.id())
    }

    async fn update_order_failed(&self, id: Uuid, failed: bool) -> Result<(), StoreError> {
        let mut orders = self.orders.lock().await;

        if let Some(order) = orders.iter_mut().find(|order| order.id() == id) {
            *order = order.clone().with_failed(failed);
        }

        Ok(())
    }

    async fn create_decision(&self, decision: &TradeDecision) -> Result<(), StoreError> {
        self.decisions.lock().await.push(decision.clone());
        Ok(())
    }

    async fn orders(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Order>, StoreError> {
        Ok(self
            .orders
            .lock()
            .await
            .iter()
            .filter(|order| order.created_at() >= from && order.created_at() <= to)
            .cloned()
            .collect())
    }
}
