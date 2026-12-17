//! Money.

use crate::Currency;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Money.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Money {
    amount: Decimal,
    currency: Currency,
}

impl Money {
    /// Creates money.
    pub const fn new(amount: Decimal, currency: Currency) -> Self {
        Self { amount, currency }
    }

    /// Returns an amount.
    pub const fn amount(&self) -> Decimal {
        self.amount
    }

    /// Returns a currency.
    pub const fn currency(&self) -> Currency {
        self.currency
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_money() -> Money {
        Money::new(Decimal::new(1_25, 2), Currency::Usd)
    }

    #[test]
    fn create() {
        let money = create_money();

        assert_eq!(money.amount(), Decimal::new(1_25, 2));
        assert_eq!(money.currency(), Currency::Usd);
    }

    #[test]
    fn round_trip_json() {
        let money = create_money();
        let json = serde_json::to_string(&money).unwrap();
        let deserialized: Money = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, money);
    }
}
