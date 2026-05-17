//! A sub-agent error.

use crate::ai_client::AiClientError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use serde::Serialize;
use tokio::sync::mpsc::error::SendError;
use uuid::Uuid;

/// A sub-agent error.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq, Serialize)]
pub enum SubAgentError {
    /// A duplicate sub-agent ID.
    DuplicateAgent(Uuid),
    /// A tool executor dropped.
    ExecutorDropped,
    /// A channel send failure.
    Send(String),
    /// An unknown sub-agent.
    UnknownAgent(Uuid),
    /// An AI client error.
    AiClient(String),
}

impl Display for SubAgentError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::DuplicateAgent(id) => write!(formatter, "duplicate sub-agent: {id}"),
            Self::ExecutorDropped => write!(formatter, "tool executor dropped"),
            Self::UnknownAgent(id) => write!(formatter, "unknown sub-agent: {id}"),
            Self::AiClient(message) | Self::Send(message) => write!(formatter, "{message}"),
        }
    }
}

impl Error for SubAgentError {}

impl From<AiClientError> for SubAgentError {
    fn from(error: AiClientError) -> Self {
        Self::AiClient(error.to_string())
    }
}

impl From<SendError<String>> for SubAgentError {
    fn from(error: SendError<String>) -> Self {
        Self::Send(error.to_string())
    }
}
