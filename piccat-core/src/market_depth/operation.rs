//! A market depth operation.

/// A market depth operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarketDepthOperation {
    /// Inserts a new row.
    Insert,
    /// Replaces a row.
    Update,
    /// Removes a row.
    Delete,
}
