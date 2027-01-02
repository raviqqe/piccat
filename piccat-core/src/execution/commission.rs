//! An execution commission.

use crate::Money;

/// An execution commission.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub struct ExecutionCommission {
    execution_id: String,
    revision: u32,
    commission: Money,
}

impl ExecutionCommission {
    /// Creates an execution commission.
    pub const fn new(execution_id: String, revision: u32, commission: Money) -> Self {
        Self {
            execution_id,
            revision,
            commission,
        }
    }

    /// Returns an execution ID.
    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    /// Returns a revision.
    pub const fn revision(&self) -> u32 {
        self.revision
    }

    /// Returns a commission.
    pub const fn commission(&self) -> Money {
        self.commission
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Currency;
    use rust_decimal::Decimal;

    #[test]
    fn create() {
        let commission = ExecutionCommission::new(
            "foo".into(),
            1,
            Money::new(Decimal::new(125, 2), Currency::Usd),
        );

        assert_eq!(commission.execution_id(), "foo");
        assert_eq!(commission.revision(), 1);
        assert_eq!(
            commission.commission(),
            Money::new(Decimal::new(125, 2), Currency::Usd),
        );
    }
}
