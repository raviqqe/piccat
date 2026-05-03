//! A permanent job error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use tokio::{
    sync::mpsc::error::SendError,
    task::{JoinError, JoinHandle},
};

/// A permanent job error.
#[derive(Debug, Eq, PartialEq)]
pub enum PermanentJobError {
    /// A job completed unexpectedly.
    Completed,
    /// A job error.
    Job(String),
    /// A join error.
    Join(String),
    /// A channel send failure.
    Send(String),
}

impl Display for PermanentJobError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Completed => write!(formatter, "job completed unexpectedly"),
            Self::Join(error) => {
                write!(formatter, "{error}")
            }
            Self::Job(message) | Self::Send(message) => {
                write!(formatter, "{message}")
            }
        }
    }
}

impl Error for PermanentJobError {}

impl From<JoinError> for PermanentJobError {
    fn from(error: JoinError) -> Self {
        Self::Join(error.to_string())
    }
}

impl From<SendError<JoinHandle<Result<(), String>>>> for PermanentJobError {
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
            PermanentJobError::Completed.to_string(),
            "job completed unexpectedly",
        );
    }

    #[test]
    fn display_failed() {
        assert_eq!(PermanentJobError::Job("boom".into()).to_string(), "boom",);
    }

    #[test]
    fn display_join() {
        assert_eq!(
            PermanentJobError::Join("test panic".into()).to_string(),
            "test panic",
        );
    }
}
