//! A trade order.

use crate::{ContractId, OrderSide, OrderType};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A trade order.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Order {
    #[serde(default = "Uuid::now_v7")]
    id: Uuid,
    contract_id: ContractId,
    side: OrderSide,
    r#type: OrderType,
    quantity: Decimal,
    #[serde(default = "Utc::now")]
    created_at: DateTime<Utc>,
}

impl Order {
    /// Creates an order.
    pub fn new(
        contract_id: ContractId,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
    ) -> Self {
        Self {
            id: Uuid::now_v7(),
            contract_id,
            side,
            r#type,
            quantity,
            created_at: Utc::now(),
        }
    }

    /// Restores an order from persistent storage.
    pub const fn restore(
        id: Uuid,
        contract_id: ContractId,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            id,
            contract_id,
            side,
            r#type,
            quantity,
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

    /// Returns a timestamp.
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_order() -> Order {
        Order::new(
            ContractId::new(0),
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(15000, 2),
            },
            Decimal::new(10, 0),
        )
    }

    #[test]
    fn create() {
        let order = create_order();

        assert_eq!(order.side(), OrderSide::Buy);
        assert_eq!(order.quantity(), Decimal::new(10, 0));
    }

    #[test]
    fn round_trip_json() {
        let order = create_order();
        let json = serde_json::to_string(&order).unwrap();
        let deserialized: Order = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, order);
    }

    #[test]
    fn restore() {
        let id = Uuid::now_v7();
        let created_at = Utc::now();
        let order = Order::restore(
            id,
            ContractId::new(0),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
            created_at,
        );

        assert_eq!(order.id(), id);
        assert_eq!(order.created_at(), created_at);
    }
}
