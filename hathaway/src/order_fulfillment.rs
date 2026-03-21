//! An order fulfillment.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A fulfillment of an order.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct OrderFulfillment {
    price: Decimal,
}

impl OrderFulfillment {
    /// Creates an order fulfillment.
    pub const fn new(price: Decimal) -> Self {
        Self { price }
    }

    /// Returns a fill price.
    pub const fn price(&self) -> Decimal {
        self.price
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let fulfillment = OrderFulfillment::new(Decimal::new(150_00, 2));

        assert_eq!(fulfillment.price(), Decimal::new(150_00, 2));
    }
}
