//! A permanent job processor error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use tokio::{sync::mpsc::error::SendError, task::JoinHandle};

/// A permanent job processor error.
#[derive(Debug, Eq, PartialEq)]
pub enum PermanentJobProcessorError {
    /// A job completed unexpectedly.
    Completed,
    /// A job panic.
    Panic(String),
    /// A channel send failure.
    Send(String),
}

impl Display for PermanentJobProcessorError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Completed => write!(formatter, "job completed unexpectedly"),
            Self::Panic(message) => write!(formatter, "{message}"),
            Self::Send(error) => write!(formatter, "{error}"),
        }
    }
}

impl Error for PermanentJobProcessorError {}

impl From<SendError<JoinHandle<()>>> for PermanentJobProcessorError {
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
            PermanentJobProcessorError::Completed.to_string(),
            "job completed unexpectedly",
        );
    }

    #[test]
    fn display_panic() {
        assert_eq!(
            PermanentJobProcessorError::Panic("test panic".into()).to_string(),
            "test panic",
        );
    }
}
