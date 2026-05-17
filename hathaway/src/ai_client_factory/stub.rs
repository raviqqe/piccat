//! A stub AI client factory.

use super::AiClientFactory;
use crate::{
    ai_client::{AiClient, AiClientError, AiResponse, StubAiClient},
    tool::{ToolCall, ToolInput},
};
use async_trait::async_trait;
use tokio::sync::Mutex;

/// A canned conversation for a stub AI client.
pub type StubAiClientConversation = Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>;

/// A stub AI client factory.
pub struct StubAiClientFactory {
    responses: Mutex<Vec<StubAiClientConversation>>,
}

impl StubAiClientFactory {
    /// Creates a stub.
    pub fn new(responses: Vec<StubAiClientConversation>) -> Self {
        Self {
            responses: Mutex::new(responses.into_iter().rev().collect()),
        }
    }
}

#[async_trait]
impl AiClientFactory for StubAiClientFactory {
    async fn create(&self) -> Result<Box<dyn AiClient + Send + Sync>, AiClientError> {
        Ok(Box::new(StubAiClient::new(
            self.responses.lock().await.pop().unwrap_or_default(),
        )))
    }
}
