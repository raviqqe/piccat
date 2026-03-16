//! A decision.

use crate::TradeDecision;
use core::time::Duration;
use serde::{Deserialize, Serialize};

/// A decision.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Decision {
    #[serde(flatten)]
    trade: TradeDecision,
    #[serde(with = "duration")]
    cycle_interval: Duration,
}

impl Decision {
    /// Creates a decision.
    pub const fn new(trade: TradeDecision, cycle_interval: Duration) -> Self {
        Self {
            trade,
            cycle_interval,
        }
    }

    /// Returns the trade decision.
    pub const fn trade(&self) -> &TradeDecision {
        &self.trade
    }

    /// Returns the cycle interval.
    pub const fn cycle_interval(&self) -> Duration {
        self.cycle_interval
    }
}

mod duration {
    use core::time::Duration;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        duration.as_secs_f64().serialize(serializer)
    }

    pub fn deserialize<'a, D: Deserializer<'a>>(deserializer: D) -> Result<Duration, D::Error> {
        f64::deserialize(deserializer).map(Duration::from_secs_f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let decision = Decision::new(
            TradeDecision::new(vec![], "Stable".into(), "Low risk".into()),
            Duration::from_secs(300),
        );

        assert!(decision.trade().actions().is_empty());
        assert_eq!(decision.cycle_interval(), Duration::from_secs(300));
    }
}
