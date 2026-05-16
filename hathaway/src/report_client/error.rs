//! A report client error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// A report client error.
#[derive(Debug, Eq, PartialEq)]
pub struct ReportClientError(String);

impl ReportClientError {
    /// Creates an error.
    pub fn new(error: impl Display) -> Self {
        Self(error.to_string())
    }
}

impl Display for ReportClientError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl Error for ReportClientError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(ReportClientError::new("throttled").to_string(), "throttled");
    }
}
