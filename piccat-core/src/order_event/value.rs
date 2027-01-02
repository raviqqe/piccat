//! An order event.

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
