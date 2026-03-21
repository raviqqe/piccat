//! An order submission.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A submission of an order.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct OrderSubmission {
    order_id: Uuid,
    fulfilled: Option<bool>,
    created_at: DateTime<Utc>,
}

impl OrderSubmission {
    /// Creates an order submission.
    pub fn new(order_id: Uuid, fulfilled: Option<bool>) -> Self {
        Self {
            order_id,
            fulfilled,
            created_at: Utc::now(),
        }
    }

    /// Restores an order submission from persistent storage.
    pub const fn restore(
        order_id: Uuid,
        fulfilled: Option<bool>,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            order_id,
            fulfilled,
            created_at,
        }
    }

    /// Returns the order identifier.
    pub const fn order_id(&self) -> Uuid {
        self.order_id
    }

    /// Returns whether the order was fulfilled.
    pub const fn fulfilled(&self) -> Option<bool> {
        self.fulfilled
    }

    /// Returns the creation timestamp.
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let id = Uuid::now_v7();
        let submission = OrderSubmission::new(id, Some(true));

        assert_eq!(submission.order_id(), id);
        assert_eq!(submission.fulfilled(), Some(true));
    }

    #[test]
    fn create_unfulfilled() {
        assert_eq!(
            OrderSubmission::new(Uuid::now_v7(), Some(false)).fulfilled(),
            Some(false),
        );
    }

    #[test]
    fn create_pending() {
        assert_eq!(OrderSubmission::new(Uuid::now_v7(), None).fulfilled(), None);
    }

    #[test]
    fn restore() {
        let id = Uuid::now_v7();
        let created_at = Utc::now();
        let submission = OrderSubmission::restore(id, Some(true), created_at);

        assert_eq!(submission.order_id(), id);
        assert_eq!(submission.fulfilled(), Some(true));
        assert_eq!(submission.created_at(), created_at);
    }

    #[test]
    fn round_trip_json() {
        let submission = OrderSubmission::new(Uuid::now_v7(), Some(false));
        let json = serde_json::to_string(&submission).unwrap();
        let deserialized: OrderSubmission = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, submission);
    }
}
