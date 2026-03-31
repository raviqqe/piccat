//! A job processor error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use tokio::{sync::mpsc::error::SendError, task::JoinHandle};

/// A job processor error.
#[derive(Debug, Eq, PartialEq)]
pub enum JobProcessorError {
    /// A job completed unexpectedly.
    Completed,
    /// A job panic.
    Panic(String),
    /// A channel send failure.
    Send(String),
}

impl Display for JobProcessorError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Completed => write!(formatter, "background job completed unexpectedly"),
            Self::Panic(message) => write!(formatter, "{message}"),
            Self::Send(error) => write!(formatter, "{error}"),
        }
    }
}

impl Error for JobProcessorError {}

impl From<SendError<JoinHandle<()>>> for JobProcessorError {
    fn from(error: SendError<JoinHandle<()>>) -> Self {
        Self::Send(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_completed() {
        assert_eq!(
            JobProcessorError::Completed.to_string(),
            "background job completed unexpectedly",
        );
    }

    #[test]
    fn display_panic() {
        assert_eq!(
            JobProcessorError::Panic("test panic".into()).to_string(),
            "test panic",
        );
    }
}
