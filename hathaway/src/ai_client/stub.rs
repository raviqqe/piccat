//! A stub AI client for testing.

use super::AiClientError;
use crate::{
    ai_client::AiClient,
    tool::{ToolInput, ToolOutput},
};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubAiClient {
    results: Mutex<Vec<Result<Vec<ToolInput>, AiClientError>>>,
}

impl StubAiClient {
    pub fn new(results: Vec<Result<Vec<ToolInput>, AiClientError>>) -> Self {
        Self {
            results: Mutex::new(results.into_iter().rev().collect()),
        }
    }
}

#[async_trait]
impl AiClient for StubAiClient {
    async fn send(&self, _outputs: &[ToolOutput]) -> Result<Vec<ToolInput>, AiClientError> {
        self.results
            .lock()
            .await
            .pop()
            .unwrap_or(Err(AiClientError::new("no more stub results")))
    }
}
