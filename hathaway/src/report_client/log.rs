//! A report client by logging.

use super::{ReportClient, ReportClientError};
use async_trait::async_trait;
use tracing::info;

/// A report client by logging.
#[derive(Debug, Default)]
pub struct LogReportClient {}

impl LogReportClient {
    /// Creates a client.
    pub const fn new() -> Self {
        Self {}
    }
}

#[async_trait]
impl ReportClient for LogReportClient {
    async fn send(&self, report: &str) -> Result<(), ReportClientError> {
        info!(report, "report");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn send_succeeds() {
        LogReportClient::new().send("body").await.unwrap();
    }
}
