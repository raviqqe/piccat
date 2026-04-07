//! A fake trade store for testing.

use super::StoreError;
use crate::{Order, OrderFulfillment, OrderSubmission, OrderValue, trade_store::TradeStore};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug)]
pub struct FakeTradeStore {
    orders: Mutex<Vec<Order>>,
    order_submissions: Mutex<Vec<OrderSubmission>>,
    order_fulfillments: Mutex<Vec<(Uuid, OrderFulfillment, DateTime<Utc>)>>,
    order_failures: Mutex<Vec<(Uuid, String, DateTime<Utc>)>>,
}

impl FakeTradeStore {
    pub fn new() -> Self {
        Self {
            orders: Mutex::new(vec![]),
            order_submissions: Mutex::new(vec![]),
            order_fulfillments: Mutex::new(vec![]),
            order_failures: Mutex::new(vec![]),
        }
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
        result: &Result<OrderFulfillment, String>,
    ) -> Result<(), StoreError> {
        match result {
            Ok(fulfillment) => self.order_fulfillments.lock().await.push((
                order_id,
                fulfillment.clone(),
                Utc::now(),
            )),
            Err(message) => {
                self.order_failures
                    .lock()
                    .await
                    .push((order_id, message.clone(), Utc::now()))
            }
        }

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
    ) -> Result<Vec<(Order, OrderSubmission)>, StoreError> {
        let orders = self.orders.lock().await;
        let fulfillments = self.order_fulfillments.lock().await;
        let failures = self.order_failures.lock().await;

        Ok(self
            .order_submissions
            .lock()
            .await
            .iter()
            .filter_map(|submission| {
                let order = orders
                    .iter()
                    .find(|order| order.id() == submission.order_id())?
                    .clone();

                if let Some((_, fulfillment, concluded_at)) = fulfillments
                    .iter()
                    .find(|(id, _, _)| *id == submission.order_id())
                {
                    (*concluded_at >= from && *concluded_at <= to).then(|| {
                        (
                            order,
                            submission.clone().with_result(Ok(fulfillment.clone())),
                        )
                    })
                } else if let Some((_, message, concluded_at)) = failures
                    .iter()
                    .find(|(id, _, _)| *id == submission.order_id())
                {
                    (*concluded_at >= from && *concluded_at <= to)
                        .then(|| (order, submission.clone().with_result(Err(message.clone()))))
                } else {
                    None
                }
            })
            .collect())
    }

    async fn order_submission(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, OrderSubmission)>, StoreError> {
        let orders = self.orders.lock().await;
        let submissions = self.order_submissions.lock().await;
        let fulfillments = self.order_fulfillments.lock().await;
        let failures = self.order_failures.lock().await;

        let order = match orders.iter().find(|order| order.id() == order_id) {
            Some(order) => order.clone(),
            None => return Ok(None),
        };

        let submission = match submissions
            .iter()
            .find(|submission| submission.order_id() == order_id)
        {
            Some(submission) => {
                if let Some((_, fulfillment, _)) =
                    fulfillments.iter().find(|(id, _, _)| *id == order_id)
                {
                    submission.clone().with_result(Ok(fulfillment.clone()))
                } else if let Some((_, message, _)) =
                    failures.iter().find(|(id, _, _)| *id == order_id)
                {
                    submission.clone().with_result(Err(message.clone()))
                } else {
                    submission.clone()
                }
            }
            None => OrderSubmission::new(order_id),
        };

        Ok(Some((order, submission)))
    }

    async fn create_order(&self, order_value: &OrderValue) -> Result<Order, StoreError> {
        let order = Order::restore(
            Uuid::now_v7(),
            order_value.contract_id(),
            order_value.side(),
            order_value.r#type(),
            order_value.quantity(),
            Utc::now(),
        );

        self.orders.lock().await.push(order.clone());

        Ok(order)
    }
}
