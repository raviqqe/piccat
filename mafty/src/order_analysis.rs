//! An order analysis.

use crate::Currency;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// An order analysis.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct OrderAnalysis {
    commission: Decimal,
    commission_currency: Currency,
}

impl OrderAnalysis {
    /// Creates an order analysis.
    pub const fn new(commission: Decimal, commission_currency: Currency) -> Self {
        Self {
            commission,
            commission_currency,
        }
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
    fn create() {
        let analysis = OrderAnalysis::new(Decimal::new(1_25, 2), Currency::Usd);

        assert_eq!(analysis.commission(), Decimal::new(1_25, 2));
        assert_eq!(analysis.commission_currency(), Currency::Usd);
    }
}
