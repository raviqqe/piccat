//! A market depth event.

use super::MarketDepthUpdate;
use chrono::{DateTime, Utc};

/// A market depth event.
#[derive(Debug, Eq, PartialEq)]
pub enum MarketDepthEvent {
    /// An update of a row.
    Update(MarketDepthUpdate),
    /// A reset of all rows.
    Reset(DateTime<Utc>),
}
