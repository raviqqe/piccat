//! An order submission.

use crate::OrderFulfillment;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A submission of an order.
// TODO Embed this into an order.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct OrderSubmission {
    order_id: Uuid,
    result: Option<Result<OrderFulfillment, String>>,
    created_at: DateTime<Utc>,
}

impl OrderSubmission {
    /// Creates an order submission.
    pub fn new(order_id: Uuid) -> Self {
        Self {
            order_id,
            result: None,
            created_at: Utc::now(),
        }
    }

    /// Restores an order submission from persistent storage.
    pub const fn restore(
        order_id: Uuid,
        result: Option<Result<OrderFulfillment, String>>,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            order_id,
            result,
            created_at,
        }
    }

    /// Returns the order ID.
    pub const fn order_id(&self) -> Uuid {
        self.order_id
    }

    /// Returns the result.
    pub const fn result(&self) -> Option<&Result<OrderFulfillment, String>> {
        self.result.as_ref()
    }

    /// Returns the creation timestamp.
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }

    /// Sets the result.
    pub fn with_result(mut self, result: Result<OrderFulfillment, String>) -> Self {
        self.result = Some(result);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn create() {
        let id = Uuid::now_v7();
        let submission = OrderSubmission::new(id);

        assert_eq!(submission.order_id(), id);
        assert_eq!(submission.result(), None);
    }

    #[test]
    fn create_fulfilled() {
        let fulfillment = OrderFulfillment::new(Decimal::new(150_00, 2));

        assert_eq!(
            OrderSubmission::new(Uuid::now_v7())
                .with_result(Ok(fulfillment.clone()))
                .result(),
            Some(&Ok(fulfillment)),
        );
    }

    #[test]
    fn create_failed() {
        assert_eq!(
            OrderSubmission::new(Uuid::now_v7())
                .with_result(Err("broker error".into()))
                .result(),
            Some(&Err("broker error".into())),
        );
    }

    #[test]
    fn restore() {
        let id = Uuid::now_v7();
        let created_at = Utc::now();
        let fulfillment = OrderFulfillment::new(Decimal::new(150_00, 2));
        let submission = OrderSubmission::restore(id, Some(Ok(fulfillment.clone())), created_at);

        assert_eq!(submission.order_id(), id);
        assert_eq!(submission.result(), Some(&Ok(fulfillment)));
        assert_eq!(submission.created_at(), created_at);
    }

    #[test]
    fn round_trip_fulfilled_json() {
        let submission = OrderSubmission::new(Uuid::now_v7())
            .with_result(Ok(OrderFulfillment::new(Decimal::new(150_00, 2))));
        let json = serde_json::to_string(&submission).unwrap();
        let deserialized: OrderSubmission = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, submission);
    }

    #[test]
    fn round_trip_failed_json() {
        let submission =
            OrderSubmission::new(Uuid::now_v7()).with_result(Err("broker error".into()));
        let json = serde_json::to_string(&submission).unwrap();
        let deserialized: OrderSubmission = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, submission);
    }
}
