//! An agent factory error.

use crate::ai_client::AiClientError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use serde::Serialize;
use tokio::sync::mpsc::error::SendError;
use uuid::Uuid;

/// An agent factory error.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub enum AgentFactoryError {
    /// A capacity limit reached.
    CapacityExceeded(usize),
    /// A duplicate agent ID.
    DuplicateAgent(Uuid),
    /// A tool executor dropped.
    ExecutorDropped,
    /// A channel send failure.
    Send(String),
    /// An unknown agent.
    UnknownAgent(Uuid),
    /// An AI client error.
    AiClient(String),
}

impl Display for AgentFactoryError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::CapacityExceeded(max) => write!(formatter, "agent capacity exceeded: {max}"),
            Self::DuplicateAgent(id) => write!(formatter, "duplicate agent: {id}"),
            Self::ExecutorDropped => write!(formatter, "tool executor dropped"),
            Self::UnknownAgent(id) => write!(formatter, "unknown agent: {id}"),
            Self::AiClient(message) | Self::Send(message) => write!(formatter, "{message}"),
        }
    }
}

impl Error for AgentFactoryError {}

impl From<AiClientError> for AgentFactoryError {
    fn from(error: AiClientError) -> Self {
        Self::AiClient(error.to_string())
    }
}

impl From<SendError<String>> for AgentFactoryError {
    fn from(error: SendError<String>) -> Self {
        Self::Send(error.to_string())
    }
}
