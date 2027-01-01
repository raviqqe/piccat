//! An execution.

mod commission;

pub use self::commission::ExecutionCommission;
use jiff::Timestamp;
use rust_decimal::Decimal;

/// An execution.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub struct Execution {
    id: String,
    revision: u32,
    price: Decimal,
    quantity: Decimal,
    executed_at: Timestamp,
}

impl Execution {
    /// Creates an execution.
    pub const fn new(
        id: String,
        revision: u32,
        price: Decimal,
        quantity: Decimal,
        executed_at: Timestamp,
    ) -> Self {
        Self {
            id,
            revision,
            price,
            quantity,
            executed_at,
        }
    }

    /// Returns an ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns a revision.
    pub const fn revision(&self) -> u32 {
        self.revision
    }

    /// Returns a price.
    pub const fn price(&self) -> Decimal {
        self.price
    }

    /// Returns a quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Returns an execution time.
    pub const fn executed_at(&self) -> Timestamp {
        self.executed_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let executed_at = "2026-12-23T14:30:00Z".parse().unwrap();
        let execution = Execution::new(
            "foo".into(),
            1,
            Decimal::new(15025, 2),
            Decimal::new(40, 0),
            executed_at,
        );

        assert_eq!(execution.id(), "foo");
        assert_eq!(execution.revision(), 1);
        assert_eq!(execution.price(), Decimal::new(15025, 2));
        assert_eq!(execution.quantity(), Decimal::new(40, 0));
        assert_eq!(execution.executed_at(), executed_at);
    }
}
