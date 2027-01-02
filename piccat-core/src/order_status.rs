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

impl OrderStatus {
    /// Returns `true` if an order is filled, cancelled, or rejected.
    pub const fn is_final(self) -> bool {
        matches!(self, Self::Filled | Self::Cancelled | Self::Rejected)
    }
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

    #[test]
    fn treat_pending_status_as_not_final() {
        assert!(!OrderStatus::Pending.is_final());
    }

    #[test]
    fn treat_accepted_status_as_not_final() {
        assert!(!OrderStatus::Accepted.is_final());
    }

    #[test]
    fn treat_partially_filled_status_as_not_final() {
        assert!(!OrderStatus::PartiallyFilled.is_final());
    }

    #[test]
    fn treat_filled_status_as_final() {
        assert!(OrderStatus::Filled.is_final());
    }

    #[test]
    fn treat_cancelled_status_as_final() {
        assert!(OrderStatus::Cancelled.is_final());
    }

    #[test]
    fn treat_rejected_status_as_final() {
        assert!(OrderStatus::Rejected.is_final());
    }
}
