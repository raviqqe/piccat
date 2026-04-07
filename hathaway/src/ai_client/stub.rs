//! A stub AI client for testing.

use super::AiClientError;
use crate::{
    ai_client::AiClient,
    tool::{ToolCall, ToolInput, ToolOutput},
};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubAiClient {
    results: Mutex<Vec<Result<Vec<ToolCall<ToolInput>>, AiClientError>>>,
}

impl StubAiClient {
    pub fn new(results: Vec<Result<Vec<ToolCall<ToolInput>>, AiClientError>>) -> Self {
        Self {
            results: Mutex::new(results.into_iter().rev().collect()),
        }
    }
}

#[async_trait]
impl AiClient for StubAiClient {
    async fn send(
        &self,
        _outputs: &[ToolCall<ToolOutput>],
    ) -> Result<Vec<ToolCall<ToolInput>>, AiClientError> {
        self.results
            .lock()
            .await
            .pop()
            .unwrap_or(Err(AiClientError::new("no more stub results")))
    }
}
