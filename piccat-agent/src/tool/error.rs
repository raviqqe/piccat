//! A tool error.

use crate::TotalValueError;
use piccat::ClientError;
use piccat_core::{JobError, RiskLimitError, store::StoreError};
use serde::Serialize;
use thiserror::Error;
use uuid::Uuid;

/// A tool error.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, Error, PartialEq, Serialize)]
pub enum ToolError {
    /// A broker error.
    #[error("{0}")]
    Broker(String),
    /// A decimal error.
    #[error("{0}")]
    Decimal(String),
    /// A disallowed chat group.
    #[error("disallowed chat group: {0}")]
    DisallowedChatGroup(Uuid),
    /// A disallowed tool.
    #[error("disallowed tool: {0}")]
    DisallowedTool(String),
    /// A tool execution error.
    #[error("{0}")]
    Execution(String),
    /// A job error.
    #[error("{0}")]
    Job(String),
    /// A JSON deserialization error.
    #[error("{0}")]
    Json(String),
    /// A look-back duration overflowed when subtracted from the current time.
    #[error("look-back duration overflow")]
    LookBackOverflow,
    /// An order submission error.
    #[error("submission of order {order_id} failed: {error}")]
    OrderSubmission {
        /// An order ID.
        order_id: Uuid,
        /// An error message.
        error: String,
    },
    /// An out-of-range value error.
    #[error("{0}")]
    OutOfRange(String),
    /// A store error.
    #[error("{0}")]
    Store(String),
    /// A total value calculation error.
    #[error("{0}")]
    TotalValue(String),
    /// An unknown order.
    #[error("unknown order: {0}")]
    UnknownOrder(Uuid),
    /// An unknown tool.
    #[error("unknown tool: {0}")]
    UnknownTool(String),
}

impl From<ClientError> for ToolError {
    fn from(error: ClientError) -> Self {
        Self::Broker(error.to_string())
    }
}

impl From<StoreError> for ToolError {
    fn from(error: StoreError) -> Self {
        Self::Store(error.to_string())
    }
}

impl From<jiff::Error> for ToolError {
    fn from(error: jiff::Error) -> Self {
        Self::OutOfRange(error.to_string())
    }
}

impl From<rust_decimal::Error> for ToolError {
    fn from(error: rust_decimal::Error) -> Self {
        Self::Decimal(error.to_string())
    }
}

impl From<serde_json::Error> for ToolError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error.to_string())
    }
}

impl From<JobError> for ToolError {
    fn from(error: JobError) -> Self {
        Self::Job(error.to_string())
    }
}

impl From<RiskLimitError> for ToolError {
    fn from(error: RiskLimitError) -> Self {
        Self::Execution(error.to_string())
    }
}

impl From<TotalValueError> for ToolError {
    fn from(error: TotalValueError) -> Self {
        Self::TotalValue(error.to_string())
    }
}
