//! A tick.

use crate::{TickType, TickValue};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A tick.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Tick {
    r#type: TickType,
    // TODO Consider a generic tick value.
    value: TickValue,
    time: DateTime<Utc>,
}

impl Tick {
    /// Creates a tick.
    pub const fn new(r#type: TickType, value: TickValue, time: DateTime<Utc>) -> Self {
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
    pub const fn value(&self) -> TickValue {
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

    fn sample_tick() -> Tick {
        Tick::new(
            TickType::Close,
            TickValue::Price(Decimal::new(15100, 2)),
            DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                .unwrap()
                .into(),
        )
    }

    #[test]
    fn create() {
        let tick = sample_tick();

        assert_eq!(tick.r#type(), TickType::Close);
        assert_eq!(tick.value(), TickValue::Price(Decimal::new(15100, 2)),);
    }

    #[test]
    fn round_trip_json() {
        let tick = sample_tick();
        let json = serde_json::to_string(&tick).unwrap();
        let deserialized: Tick = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, tick);
    }
}
