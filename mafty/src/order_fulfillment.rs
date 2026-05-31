//! An order fulfillment.

use crate::Currency;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A fulfillment of an order.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct OrderFulfillment {
    price: Decimal,
    quantity: Decimal,
    commission: Decimal,
    commission_currency: Currency,
}

impl OrderFulfillment {
    /// Creates an order fulfillment.
    pub const fn new(
        price: Decimal,
        quantity: Decimal,
        commission: Decimal,
        commission_currency: Currency,
    ) -> Self {
        Self {
            price,
            quantity,
            commission,
            commission_currency,
        }
    }

    /// Returns a fill price.
    pub const fn price(&self) -> Decimal {
        self.price
    }

    /// Returns a fill quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns a commission.
    pub const fn commission(&self) -> Decimal {
        self.commission
    }

    /// Returns a commission currency.
    pub const fn commission_currency(&self) -> Currency {
        self.commission_currency
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[expect(clippy::inconsistent_digit_grouping)]
    fn create() {
        let fulfillment = OrderFulfillment::new(
            Decimal::new(150_00, 2),
            Decimal::new(10, 0),
            Decimal::new(1_25, 2),
            Currency::Usd,
        );

        assert_eq!(fulfillment.price(), Decimal::new(150_00, 2));
        assert_eq!(fulfillment.quantity(), Decimal::new(10, 0));
        assert_eq!(fulfillment.commission(), Decimal::new(1_25, 2));
        assert_eq!(fulfillment.commission_currency(), Currency::Usd);
    }
}
