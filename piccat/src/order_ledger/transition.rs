//! An order transition.

use piccat_core::{Order, OrderEvent, OrderOutcome};

/// An order transition.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderTransition {
    order: Order,
    event: OrderEvent,
    before: OrderOutcome,
    after: OrderOutcome,
}

impl OrderTransition {
    /// Creates an order transition.
    pub const fn new(
        order: Order,
        event: OrderEvent,
        before: OrderOutcome,
        after: OrderOutcome,
    ) -> Self {
        Self {
            order,
            event,
            before,
            after,
        }
    }

    /// Returns an order.
    pub const fn order(&self) -> &Order {
        &self.order
    }

    /// Returns an event.
    pub const fn event(&self) -> &OrderEvent {
        &self.event
    }

    /// Returns an outcome before the event.
    pub const fn before(&self) -> &OrderOutcome {
        &self.before
    }

    /// Returns an outcome after the event.
    pub const fn after(&self) -> &OrderOutcome {
        &self.after
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::sample_time;
    use piccat_core::{
        ContractId, OrderEventValue, OrderSide, OrderStatus, OrderType, TimeInForce,
    };
    use rust_decimal::Decimal;
    use uuid::Uuid;

    #[test]
    fn create() {
        let order = Order::new(
            Uuid::now_v7(),
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
            TimeInForce::Day,
            sample_time(),
        );
        let event = OrderEvent::new(1, order.id(), OrderEventValue::Acceptance, sample_time());
        let before = OrderOutcome::new(OrderStatus::Pending, None, None);
        let after = OrderOutcome::new(OrderStatus::Accepted, None, None);
        let transition =
            OrderTransition::new(order.clone(), event.clone(), before.clone(), after.clone());

        assert_eq!(transition.order(), &order);
        assert_eq!(transition.event(), &event);
        assert_eq!(transition.before(), &before);
        assert_eq!(transition.after(), &after);
    }
}
