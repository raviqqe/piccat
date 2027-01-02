//! An order event.

use super::OrderEventKind;
use crate::{Execution, ExecutionCommission};

/// An order event.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub enum OrderEventValue {
    /// An acceptance of an order.
    Acceptance,
    /// An execution of an order.
    Execution(Execution),
    /// A commission of an execution.
    Commission(ExecutionCommission),
    /// A cancellation of an order.
    Cancellation {
        /// A reason.
        reason: String,
    },
    /// A rejection of an order.
    Rejection {
        /// A reason.
        reason: String,
    },
}

impl OrderEventValue {
    /// Returns a kind.
    pub const fn kind(&self) -> OrderEventKind {
        match self {
            Self::Acceptance => OrderEventKind::Acceptance,
            Self::Execution(_) => OrderEventKind::Execution,
            Self::Commission(_) => OrderEventKind::Commission,
            Self::Cancellation { .. } => OrderEventKind::Cancellation,
            Self::Rejection { .. } => OrderEventKind::Rejection,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Currency, Money};
    use jiff::Timestamp;
    use rust_decimal::Decimal;

    #[test]
    fn return_kinds() {
        assert_eq!(
            OrderEventValue::Acceptance.kind(),
            OrderEventKind::Acceptance,
        );
        assert_eq!(
            OrderEventValue::Execution(Execution::new(
                "foo".into(),
                0,
                Decimal::new(15025, 2),
                Decimal::new(40, 0),
                Timestamp::UNIX_EPOCH,
            ))
            .kind(),
            OrderEventKind::Execution,
        );
        assert_eq!(
            OrderEventValue::Commission(ExecutionCommission::new(
                "foo".into(),
                0,
                Money::new(Decimal::new(125, 2), Currency::Usd),
            ))
            .kind(),
            OrderEventKind::Commission,
        );
        assert_eq!(
            OrderEventValue::Cancellation {
                reason: "foo".into(),
            }
            .kind(),
            OrderEventKind::Cancellation,
        );
        assert_eq!(
            OrderEventValue::Rejection {
                reason: "foo".into(),
            }
            .kind(),
            OrderEventKind::Rejection,
        );
    }
}
