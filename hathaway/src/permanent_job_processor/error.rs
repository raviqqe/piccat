//! A permanent job error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use tokio::{sync::mpsc::error::SendError, task::JoinHandle};

/// A permanent job error.
#[derive(Debug, Eq, PartialEq)]
pub enum PermanentJobError {
    /// A job completed unexpectedly.
    Completed,
    /// A job panic.
    Panic(String),
    /// A channel send failure.
    Send(String),
}

impl Display for PermanentJobError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Completed => write!(formatter, "job completed unexpectedly"),
            Self::Panic(message) => write!(formatter, "{message}"),
            Self::Send(error) => write!(formatter, "{error}"),
        }
    }
}

impl Error for PermanentJobError {}

impl From<SendError<JoinHandle<()>>> for PermanentJobError {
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
            PermanentJobError::Completed.to_string(),
            "job completed unexpectedly",
        );
    }

    #[test]
    fn display_panic() {
        assert_eq!(
            PermanentJobError::Panic("test panic".into()).to_string(),
            "test panic",
        );
    }
}
