//! A tick set.

use crate::Tick;
use rust_decimal::Decimal;

/// A tick set.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TickSet {
    prices: Vec<Tick<Decimal>>,
    sizes: Vec<Tick<u64>>,
}

impl TickSet {
    /// Creates a tick set.
    pub const fn new(prices: Vec<Tick<Decimal>>, sizes: Vec<Tick<u64>>) -> Self {
        Self { prices, sizes }
    }

    /// Returns price ticks.
    pub fn prices(&self) -> &[Tick<Decimal>] {
        &self.prices
    }

    /// Returns size ticks.
    pub fn sizes(&self) -> &[Tick<u64>] {
        &self.sizes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TickType;
    use chrono::DateTime;

    #[test]
    fn create_empty() {
        let set = TickSet::default();

        assert!(set.prices().is_empty());
        assert!(set.sizes().is_empty());
    }

    #[test]
    fn create_with_ticks() {
        let time = DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into();

        let set = TickSet::new(
            vec![Tick::new(TickType::Close, Decimal::new(15100, 2), time)],
            vec![Tick::new(TickType::Volume, 1_000_000u64, time)],
        );

        assert_eq!(set.prices().len(), 1);
        assert_eq!(set.sizes().len(), 1);
    }
}
