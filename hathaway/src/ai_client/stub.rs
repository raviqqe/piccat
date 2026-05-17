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
    received_texts: Arc<Mutex<Vec<String>>>,
    received_outputs: Arc<Mutex<Vec<Vec<ToolCall<ToolOutput>>>>>,
}

impl StubAiClient {
    pub fn new(results: Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>) -> Self {
        Self {
            results: Mutex::new(results.into_iter().rev().collect()),
            received_texts: Default::default(),
            received_outputs: Default::default(),
        }
    }

    pub fn received_texts(&self) -> Arc<Mutex<Vec<String>>> {
        self.received_texts.clone()
    }

    pub fn received_outputs(&self) -> Arc<Mutex<Vec<Vec<ToolCall<ToolOutput>>>>> {
        self.received_outputs.clone()
    }
}

#[async_trait]
impl AiClient for StubAiClient {
    async fn send(
        &self,
        text: &str,
        outputs: &[ToolCall<ToolOutput>],
    ) -> Result<AiResponse<ToolCall<ToolInput>>, AiClientError> {
        self.received_texts.lock().await.push(text.into());
        self.received_outputs.lock().await.push(outputs.to_vec());

        self.results
            .lock()
            .await
            .pop()
            .unwrap_or(Err(AiClientError::new("no more stub results")))
    }
}
