//! An order.

use crate::{ContractId, OrderSide, OrderType};
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// An order.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
pub struct OrderValue {
    contract_id: ContractId,
    side: OrderSide,
    r#type: OrderType,
    quantity: Decimal,
}

impl OrderValue {
    /// Creates an order.
    pub const fn new(
        contract_id: ContractId,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
    ) -> Self {
        Self {
            contract_id,
            side,
            r#type,
            quantity,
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
        );

        assert_eq!(value.contract_id(), ContractId::new(1));
        assert_eq!(value.side(), OrderSide::Buy);
        assert_eq!(value.quantity(), Decimal::new(10, 0));
    }

    #[test]
    fn round_trip_json() {
        let value = OrderValue::new(
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(5, 0),
        );
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: OrderValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }
}
