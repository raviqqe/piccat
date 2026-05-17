//! A tool error.

use crate::{JobError, agent_factory::AgentFactoryError, broker::BrokerError, store::StoreError};
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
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
    /// An agent factory error.
    AgentFactory(AgentFactoryError),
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
            | Self::Store(message) => write!(formatter, "{message}"),
            Self::AgentFactory(error) => write!(formatter, "{error}"),
            Self::LookBackOverflow => write!(formatter, "look-back duration overflow"),
            Self::UnknownOrder(id) => write!(formatter, "unknown order: {id}"),
            Self::UnknownTool(name) => write!(formatter, "unknown tool: {name}"),
        }
    }
}

impl Error for ToolError {}

impl From<BrokerError> for ToolError {
    fn from(error: BrokerError) -> Self {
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

impl From<AgentFactoryError> for ToolError {
    fn from(error: AgentFactoryError) -> Self {
        Self::AgentFactory(error)
    }
}
