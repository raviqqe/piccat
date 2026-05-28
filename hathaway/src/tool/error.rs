//! A tool error.

use crate::TotalValueError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use gigi::ClientError;
use mafty::{JobError, store::StoreError};
use serde::Serialize;
use uuid::Uuid;

/// A tool error.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub enum ToolError {
    /// A broker error.
    Broker(String),
    /// A decimal error.
    Decimal(String),
    /// A disallowed chat group.
    DisallowedChatGroup(Uuid),
    /// A disallowed tool.
    DisallowedTool(String),
    /// A tool execution error.
    Execution(String),
    /// A job error.
    Job(String),
    /// A JSON deserialization error.
    Json(String),
    /// A look-back duration overflowed when subtracted from the current time.
    LookBackOverflow,
    /// An out-of-range value error.
    OutOfRange(String),
    /// A store error.
    Store(String),
    /// A total value calculation error.
    TotalValue(String),
    /// An unknown order.
    UnknownOrder(Uuid),
    /// An unknown tool.
    UnknownTool(String),
}

impl Display for ToolError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Broker(message)
            | Self::Decimal(message)
            | Self::Execution(message)
            | Self::Job(message)
            | Self::Json(message)
            | Self::OutOfRange(message)
            | Self::Store(message)
            | Self::TotalValue(message) => write!(formatter, "{message}"),
            Self::DisallowedChatGroup(id) => write!(formatter, "disallowed chat group: {id}"),
            Self::DisallowedTool(name) => write!(formatter, "disallowed tool: {name}"),
            Self::LookBackOverflow => write!(formatter, "look-back duration overflow"),
            Self::UnknownOrder(id) => write!(formatter, "unknown order: {id}"),
            Self::UnknownTool(name) => write!(formatter, "unknown tool: {name}"),
        }
    }
}

impl Error for ToolError {}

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

impl From<chrono::OutOfRangeError> for ToolError {
    fn from(error: chrono::OutOfRangeError) -> Self {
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

impl From<TotalValueError> for ToolError {
    fn from(error: TotalValueError) -> Self {
        Self::TotalValue(error.to_string())
    }
}
