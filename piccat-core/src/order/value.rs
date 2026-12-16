//! An order.

use super::{OrderSide, OrderType, TimeInForce};
use crate::ContractId;
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// An order.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
pub struct OrderValue {
    contract_id: ContractId,
    side: OrderSide,
    r#type: OrderType,
    quantity: Decimal,
    time_in_force: TimeInForce,
}

impl OrderValue {
    /// Creates an order.
    pub const fn new(
        contract_id: ContractId,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
        time_in_force: TimeInForce,
    ) -> Self {
        Self {
            contract_id,
            side,
            r#type,
            quantity,
            time_in_force,
        }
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let value = OrderValue::new(
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(15000, 2),
            },
            Decimal::new(10, 0),
            TimeInForce::Day,
        );

        assert_eq!(value.contract_id(), ContractId::new(1));
        assert_eq!(value.side(), OrderSide::Buy);
        assert_eq!(value.quantity(), Decimal::new(10, 0));
        assert_eq!(value.time_in_force(), TimeInForce::Day);
    }

    #[test]
    fn round_trip_json() {
        let value = OrderValue::new(
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(5, 0),
            TimeInForce::FillOrKill,
        );
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: OrderValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }
}
