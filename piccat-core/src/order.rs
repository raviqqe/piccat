//! A trade order.

mod side;
mod time_in_force;
mod r#type;
mod value;

pub use self::{
    side::OrderSide,
    time_in_force::{TimeInForce, TimeInForceError},
    r#type::OrderType,
    value::OrderValue,
};
use crate::ContractId;
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A trade order.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Order {
    id: Uuid,
    contract_id: ContractId,
    side: OrderSide,
    r#type: OrderType,
    quantity: Decimal,
    time_in_force: TimeInForce,
    created_at: Timestamp,
}

impl Order {
    /// Restores an order from persistent storage.
    pub const fn restore(
        id: Uuid,
        contract_id: ContractId,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
        time_in_force: TimeInForce,
        created_at: Timestamp,
    ) -> Self {
        Self {
            id,
            contract_id,
            side,
            r#type,
            quantity,
            time_in_force,
            created_at,
        }
    }

    /// Returns an ID.
    pub const fn id(&self) -> Uuid {
        self.id
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.contract_id
    }

    /// Returns an order side.
    pub const fn side(&self) -> OrderSide {
        self.side
    }

    /// Returns a type.
    pub const fn r#type(&self) -> OrderType {
        self.r#type
    }

    /// Returns a quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns a time in force.
    pub const fn time_in_force(&self) -> TimeInForce {
        self.time_in_force
    }

    /// Returns a timestamp.
    pub const fn created_at(&self) -> Timestamp {
        self.created_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore() {
        let id = Uuid::now_v7();
        let created_at = Timestamp::now();
        let order = Order::restore(
            id,
            ContractId::new(0),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
            TimeInForce::FillOrKill,
            created_at,
        );

        assert_eq!(order.id(), id);
        assert_eq!(order.side(), OrderSide::Buy);
        assert_eq!(order.quantity(), Decimal::new(10, 0));
        assert_eq!(order.time_in_force(), TimeInForce::FillOrKill);
        assert_eq!(order.created_at(), created_at);
    }

    #[test]
    fn round_trip_json() {
        let order = Order::restore(
            Uuid::now_v7(),
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(15000, 2),
            },
            Decimal::new(10, 0),
            TimeInForce::Day,
            Timestamp::now(),
        );
        let json = serde_json::to_string(&order).unwrap();
        let deserialized: Order = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, order);
    }
}
