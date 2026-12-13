//! A market data history.

use crate::{ContractId, Tick};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A market data history.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct MarketDataHistory {
    contract_id: ContractId,
    since: DateTime<Utc>,
    price_ticks: Vec<Tick<Decimal>>,
    size_ticks: Vec<Tick<u64>>,
}

impl MarketDataHistory {
    /// Creates a market data history.
    pub const fn new(
        contract_id: ContractId,
        since: DateTime<Utc>,
        price_ticks: Vec<Tick<Decimal>>,
        size_ticks: Vec<Tick<u64>>,
    ) -> Self {
        Self {
            contract_id,
            since,
            price_ticks,
            size_ticks,
        }
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.contract_id
    }

    /// Returns a start time.
    pub const fn since(&self) -> DateTime<Utc> {
        self.since
    }

    /// Returns price ticks.
    pub fn price_ticks(&self) -> &[Tick<Decimal>] {
        &self.price_ticks
    }

    /// Returns size ticks.
    pub fn size_ticks(&self) -> &[Tick<u64>] {
        &self.size_ticks
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TickType;

    fn sample_since() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T15:30:00Z")
            .unwrap()
            .into()
    }

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_history() -> MarketDataHistory {
        MarketDataHistory::new(
            ContractId::new(7),
            sample_since(),
            vec![Tick::new(
                TickType::Last,
                Decimal::new(15100, 2),
                sample_time(),
            )],
            vec![Tick::new(TickType::Volume, 1_000_000, sample_time())],
        )
    }

    #[test]
    fn create() {
        let history = sample_history();

        assert_eq!(history.contract_id(), ContractId::new(7));
        assert_eq!(history.since(), sample_since());
        assert_eq!(history.price_ticks().len(), 1);
        assert_eq!(history.size_ticks().len(), 1);
    }

    #[test]
    fn round_trip_json() {
        let history = sample_history();
        let json = serde_json::to_string(&history).unwrap();

        assert_eq!(
            serde_json::from_str::<MarketDataHistory>(&json).unwrap(),
            history,
        );
    }
}
