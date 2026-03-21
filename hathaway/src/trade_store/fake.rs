//! A fake trade store for testing.

use super::StoreError;
use crate::{Order, OrderSubmission, TradeDecision, trade_store::TradeStore};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug)]
pub struct FakeTradeStore {
    orders: Mutex<Vec<Order>>,
    order_submissions: Mutex<Vec<OrderSubmission>>,
    decisions: Mutex<Vec<TradeDecision>>,
}

impl FakeTradeStore {
    pub fn new() -> Self {
        Self {
            orders: Mutex::new(vec![]),
            order_submissions: Mutex::new(vec![]),
            decisions: Mutex::new(vec![]),
        }
    }

    pub async fn recorded_decisions(&self) -> Vec<TradeDecision> {
        self.decisions.lock().await.clone()
    }
}

#[async_trait]
impl TradeStore for FakeTradeStore {
    async fn create_order_submission(
        &self,
        submission: &OrderSubmission,
    ) -> Result<(), StoreError> {
        self.order_submissions.lock().await.push(submission.clone());
        Ok(())
    }

    async fn update_order_submission(
        &self,
        order_id: Uuid,
        fulfilled: bool,
    ) -> Result<(), StoreError> {
        let mut submissions = self.order_submissions.lock().await;

        if let Some(submission) = submissions.iter_mut().find(|s| s.order_id() == order_id) {
            *submission = submission.clone().with_fulfilled(fulfilled);
        }

        Ok(())
    }

    async fn create_decision(&self, decision: &TradeDecision) -> Result<(), StoreError> {
        self.orders.lock().await.extend(
            decision
                .actions()
                .iter()
                .map(|action| action.order().clone()),
        );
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

    async fn order_submissions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<OrderSubmission>, StoreError> {
        let orders = self.orders.lock().await;

        Ok(self
            .order_submissions
            .lock()
            .await
            .iter()
            .filter(|submission| {
                orders.iter().any(|order| {
                    order.id() == submission.order_id()
                        && order.created_at() >= from
                        && order.created_at() <= to
                })
            })
            .cloned()
            .collect())
    }
}
