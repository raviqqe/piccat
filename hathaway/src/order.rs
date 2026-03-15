//! A trade order.

use crate::{OrderSide, OrderType};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A trade order for a single asset.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Order {
    id: Uuid,
    symbol: String,
    side: OrderSide,
    r#type: OrderType,
    quantity: Decimal,
    failed: Option<bool>,
    created_at: DateTime<Utc>,
}

impl Order {
    /// Creates an order.
    pub fn new(symbol: String, side: OrderSide, r#type: OrderType, quantity: Decimal) -> Self {
        Self {
            id: Uuid::new_v4(),
            symbol,
            side,
            r#type,
            quantity,
            failed: None,
            created_at: Utc::now(),
        }
    }

    /// Restores an order from persistent storage.
    pub const fn restore(
        id: Uuid,
        symbol: String,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
        failed: Option<bool>,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            id,
            symbol,
            side,
            r#type,
            quantity,
            failed,
            created_at,
        }
    }

    /// Returns the order identifier.
    pub const fn id(&self) -> Uuid {
        self.id
    }

    /// Returns the ticker symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Returns the order side.
    pub const fn side(&self) -> OrderSide {
        self.side
    }

    /// Returns the order type.
    pub const fn r#type(&self) -> OrderType {
        self.r#type
    }

    /// Returns the order quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns whether the order submission failed.
    pub const fn failed(&self) -> Option<bool> {
        self.failed
    }

    /// Sets the failure flag.
    pub const fn with_failed(mut self, failed: bool) -> Self {
        self.failed = Some(failed);
        self
    }

    /// Returns the creation timestamp.
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_order() -> Order {
        Order::new(
            "AAPL".into(),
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

        assert_eq!(order.symbol(), "AAPL");
        assert_eq!(order.side(), OrderSide::Buy);
        assert_eq!(order.quantity(), Decimal::new(10, 0));
        assert_eq!(order.failed(), None);
    }

    #[test]
    fn set_failed() {
        assert_eq!(create_order().with_failed(true).failed(), Some(true));
        assert_eq!(create_order().with_failed(false).failed(), Some(false));
    }

    #[test]
    fn round_trip_json() {
        let order = create_order();
        let json = serde_json::to_string(&order).unwrap();
        let deserialized: Order = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, order);
    }

    #[test]
    fn assign_unique_id() {
        let first = create_order();
        let second = create_order();

        assert_ne!(first.id(), second.id());
    }

    #[test]
    fn restore() {
        let id = Uuid::new_v4();
        let created_at = Utc::now();
        let order = Order::restore(
            id,
            "AAPL".into(),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
            Some(false),
            created_at,
        );

        assert_eq!(order.id(), id);
        assert_eq!(order.failed(), Some(false));
        assert_eq!(order.created_at(), created_at);
    }
}
