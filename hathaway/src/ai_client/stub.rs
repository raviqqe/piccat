//! A stub AI client for testing.

use super::{AiClientError, AiResponse};
use crate::{
    ai_client::AiClient,
    tool::{ToolCall, ToolInput, ToolOutput},
};
use alloc::sync::Arc;
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug, Default)]
pub struct StubAiClient {
    results: Mutex<Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>>,
    received_outputs: Arc<Mutex<Vec<Vec<ToolCall<ToolOutput>>>>>,
}

impl StubAiClient {
    pub fn new(results: Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>) -> Self {
        Self {
            results: Mutex::new(results.into_iter().rev().collect()),
            received_outputs: Default::default(),
        }
    }

    // TODO Used by `agent::tests` once those are rewritten against
    // `gigi::StubBrokerClient`.
    #[allow(dead_code)]
    pub fn received_outputs(&self) -> Arc<Mutex<Vec<Vec<ToolCall<ToolOutput>>>>> {
        self.received_outputs.clone()
    }
}

#[async_trait]
impl AiClient for StubAiClient {
    async fn send(
        &self,
        _text: &str,
        outputs: &[ToolCall<ToolOutput>],
    ) -> Result<AiResponse<ToolCall<ToolInput>>, AiClientError> {
        self.received_outputs.lock().await.push(outputs.to_vec());

        self.results
            .lock()
            .await
            .pop()
            .unwrap_or(Err(AiClientError::new("no more stub results")))
    }
}
