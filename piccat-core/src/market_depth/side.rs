//! A market depth side.

/// A side of a market depth.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarketDepthSide {
    /// The bid side.
    Bid,
    /// The ask side.
    Ask,
}
