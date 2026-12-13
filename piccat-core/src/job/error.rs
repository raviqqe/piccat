//! A job error.

use thiserror::Error;
use tokio::{
    sync::mpsc::error::SendError,
    task::{JoinError, JoinHandle},
};

/// A job error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum JobError {
    /// A job completed unexpectedly.
    #[error("job completed unexpectedly")]
    Completed,
    /// A job error.
    #[error("{0}")]
    Job(String),
    /// A join error.
    #[error("{0}")]
    Join(String),
    /// A channel send failure.
    #[error("{0}")]
    Send(String),
}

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
