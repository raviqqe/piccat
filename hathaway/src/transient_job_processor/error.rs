//! A transient job error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use tokio::{sync::mpsc::error::SendError, task::JoinHandle};

/// A transient job error.
#[derive(Debug, Eq, PartialEq)]
pub enum TransientJobError {
    /// A job failure.
    Failed(String),
    /// A job panic.
    Panic(String),
    /// A channel send failure.
    Send(String),
}

impl Display for TransientJobError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Failed(message) | Self::Panic(message) | Self::Send(message) => {
                write!(formatter, "{message}")
            }
        }
    }
}

impl Error for TransientJobError {}

impl From<SendError<JoinHandle<Result<(), String>>>> for TransientJobError {
    fn from(error: SendError<JoinHandle<Result<(), String>>>) -> Self {
        Self::Send(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_failed() {
        assert_eq!(
            TransientJobError::Failed("store: timeout".into()).to_string(),
            "store: timeout",
        );
    }

    #[test]
    fn display_panic() {
        assert_eq!(
            TransientJobError::Panic("test panic".into()).to_string(),
            "test panic",
        );
    }
}
