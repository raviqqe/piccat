//! An order status.

use serde::Serialize;

/// An order status.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    /// A pending order.
    Pending,
    /// An accepted order.
    Accepted,
    /// A partially filled order.
    PartiallyFilled,
    /// A filled order.
    Filled,
    /// A cancelled order.
    Cancelled,
    /// A rejected order.
    Rejected,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize() {
        assert_eq!(
            serde_json::to_string(&OrderStatus::PartiallyFilled).unwrap(),
            "\"partially_filled\"",
        );
    }
}
