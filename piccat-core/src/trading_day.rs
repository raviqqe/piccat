//! A trading day.

mod session;

pub use self::session::TradingSession;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};

/// A trading day.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TradingDay {
    date: Date,
    sessions: Vec<TradingSession>,
    regular_sessions: Vec<TradingSession>,
}

impl TradingDay {
    /// Creates a trading day.
    pub const fn new(
        date: Date,
        sessions: Vec<TradingSession>,
        regular_sessions: Vec<TradingSession>,
    ) -> Self {
        Self {
            date,
            sessions,
            regular_sessions,
        }
    }

    /// Returns a date.
    pub const fn date(&self) -> Date {
        self.date
    }

    /// Returns trading sessions.
    pub fn sessions(&self) -> &[TradingSession] {
        &self.sessions
    }

    /// Returns regular trading sessions.
    pub fn regular_sessions(&self) -> &[TradingSession] {
        &self.regular_sessions
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    fn create_session(start: &str, end: &str) -> TradingSession {
        TradingSession::new(start.parse().unwrap(), end.parse().unwrap())
    }

    fn create_day() -> TradingDay {
        TradingDay::new(
            date(2026, 12, 23),
            vec![create_session(
                "2026-12-23T09:00:00Z",
                "2026-12-24T01:00:00Z",
            )],
            vec![create_session(
                "2026-12-23T14:30:00Z",
                "2026-12-23T21:00:00Z",
            )],
        )
    }

    #[test]
    fn create() {
        let day = create_day();

        assert_eq!(day.date(), date(2026, 12, 23));
        assert_eq!(
            day.sessions(),
            [create_session(
                "2026-12-23T09:00:00Z",
                "2026-12-24T01:00:00Z"
            )],
        );
        assert_eq!(
            day.regular_sessions(),
            [create_session(
                "2026-12-23T14:30:00Z",
                "2026-12-23T21:00:00Z"
            )],
        );
    }

    #[test]
    fn create_holiday() {
        let day = TradingDay::new(date(2026, 12, 25), vec![], vec![]);

        assert_eq!(day.date(), date(2026, 12, 25));
        assert!(day.sessions().is_empty());
        assert!(day.regular_sessions().is_empty());
    }

    #[test]
    fn round_trip_json() {
        let day = create_day();
        let json = serde_json::to_string(&day).unwrap();

        assert_eq!(serde_json::from_str::<TradingDay>(&json).unwrap(), day);
    }
}
