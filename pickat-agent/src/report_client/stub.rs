use super::{ReportClient, ReportClientError};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug, Default)]
pub struct StubReportClient {
    sent: Mutex<Vec<String>>,
}

impl StubReportClient {
    pub fn new() -> Self {
        Self {
            sent: Mutex::new(vec![]),
        }
    }

    pub async fn sent(&self) -> Vec<String> {
        self.sent.lock().await.clone()
    }
}

#[async_trait]
impl ReportClient for StubReportClient {
    async fn send(&self, report: &str) -> Result<(), ReportClientError> {
        self.sent.lock().await.push(report.to_owned());

        Ok(())
    }
}
