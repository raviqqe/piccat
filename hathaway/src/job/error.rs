//! A job error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use tokio::{
    sync::mpsc::error::SendError,
    task::{JoinError, JoinHandle},
};

/// A job error.
#[derive(Debug, Eq, PartialEq)]
pub enum JobError {
    /// A job completed unexpectedly.
    Completed,
    /// A job error.
    Job(String),
    /// A join error.
    Join(String),
    /// A channel send failure.
    Send(String),
}

impl Display for JobError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Completed => write!(formatter, "job completed unexpectedly"),
            Self::Job(message) | Self::Join(message) | Self::Send(message) => {
                write!(formatter, "{message}")
            }
        }
    }
}

impl Error for JobError {}

impl From<JoinError> for JobError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

impl From<SendError<JoinHandle<Result<(), String>>>> for JobError {
    fn from(error: SendError<JoinHandle<Result<(), String>>>) -> Self {
        Self::Send(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_completed() {
        assert_eq!(
            JobError::Completed.to_string(),
            "job completed unexpectedly"
        );
    }

    #[test]
    fn display_job() {
        assert_eq!(JobError::Job("boom".into()).to_string(), "boom");
    }

    #[test]
    fn display_join() {
        assert_eq!(
            JobError::Join("test panic".into()).to_string(),
            "test panic"
        );
    }

    #[test]
    fn display_send() {
        assert_eq!(JobError::Send("closed".into()).to_string(), "closed");
    }
}
