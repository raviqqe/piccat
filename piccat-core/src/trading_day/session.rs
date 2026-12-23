//! A trading session.

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

/// A trading session.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TradingSession {
    start: Timestamp,
    end: Timestamp,
}

impl TradingSession {
    /// Creates a trading session.
    pub const fn new(start: Timestamp, end: Timestamp) -> Self {
        Self { start, end }
    }

    /// Returns a start time.
    pub const fn start(&self) -> Timestamp {
        self.start
    }

    /// Returns an end time.
    pub const fn end(&self) -> Timestamp {
        self.end
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_session() -> TradingSession {
        TradingSession::new(
            "2026-12-23T14:30:00Z".parse().unwrap(),
            "2026-12-23T21:00:00Z".parse().unwrap(),
        )
    }

    #[test]
    fn create() {
        let session = create_session();

        assert_eq!(session.start(), "2026-12-23T14:30:00Z".parse().unwrap());
        assert_eq!(session.end(), "2026-12-23T21:00:00Z".parse().unwrap());
    }

    #[test]
    fn round_trip_json() {
        let session = create_session();
        let json = serde_json::to_string(&session).unwrap();

        assert_eq!(
            serde_json::from_str::<TradingSession>(&json).unwrap(),
            session,
        );
    }
}
