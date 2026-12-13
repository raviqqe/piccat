//! A tick.

use crate::TickType;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A tick.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Tick<T> {
    r#type: TickType,
    value: T,
    time: DateTime<Utc>,
}

impl<V: Copy> Tick<V> {
    /// Creates a tick.
    pub const fn new(r#type: TickType, value: V, time: DateTime<Utc>) -> Self {
        Self {
            r#type,
            value,
            time,
        }
    }

    /// Returns a tick type.
    pub const fn r#type(&self) -> TickType {
        self.r#type
    }

    /// Returns a tick value.
    pub const fn value(&self) -> V {
        self.value
    }

    /// Returns a tick time.
    pub const fn time(&self) -> DateTime<Utc> {
        self.time
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    fn sample_tick() -> Tick<Decimal> {
        Tick::new(
            TickType::Close,
            Decimal::new(15100, 2),
            DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                .unwrap()
                .into(),
        )
    }

    #[test]
    fn create() {
        let tick = sample_tick();

        assert_eq!(tick.r#type(), TickType::Close);
        assert_eq!(tick.value(), Decimal::new(15100, 2));
    }

    #[test]
    fn round_trip_json() {
        let tick = sample_tick();
        let json = serde_json::to_string(&tick).unwrap();
        let deserialized: Tick<Decimal> = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, tick);
    }
}
