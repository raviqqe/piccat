//! An order event.

mod kind;
mod value;

pub use self::{
    kind::{OrderEventKind, OrderEventKindError},
    value::OrderEventValue,
};
use jiff::Timestamp;
use uuid::Uuid;

/// An order event.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub struct OrderEvent {
    sequence: u64,
    order_id: Uuid,
    value: OrderEventValue,
    created_at: Timestamp,
}

impl OrderEvent {
    /// Creates an order event.
    pub const fn new(
        sequence: u64,
        order_id: Uuid,
        value: OrderEventValue,
        created_at: Timestamp,
    ) -> Self {
        Self {
            sequence,
            order_id,
            value,
            created_at,
        }
    }

    /// Returns a sequence number.
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Returns an order ID.
    pub const fn order_id(&self) -> Uuid {
        self.order_id
    }

    /// Returns a value.
    pub const fn value(&self) -> &OrderEventValue {
        &self.value
    }

    /// Returns a creation time.
    pub const fn created_at(&self) -> Timestamp {
        self.created_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let order_id = Uuid::now_v7();
        let created_at = Timestamp::now();
        let event = OrderEvent::new(
            42,
            order_id,
            OrderEventValue::Cancellation {
                reason: "foo".into(),
            },
            created_at,
        );

        assert_eq!(event.sequence(), 42);
        assert_eq!(event.order_id(), order_id);
        assert_eq!(
            event.value(),
            &OrderEventValue::Cancellation {
                reason: "foo".into(),
            },
        );
        assert_eq!(event.created_at(), created_at);
    }
}
