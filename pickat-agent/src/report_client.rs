//! A report client.

#[cfg(feature = "aws")]
mod aws;
mod error;
mod log;
#[cfg(test)]
mod stub;

#[cfg(feature = "aws")]
pub use self::aws::AwsReportClient;
#[cfg(test)]
pub use self::stub::StubReportClient;
pub use self::{error::ReportClientError, log::LogReportClient};
use async_trait::async_trait;

/// A report client.
#[async_trait]
pub trait ReportClient {
    /// Sends a report.
    async fn send(&self, report: &str) -> Result<(), ReportClientError>;
}
