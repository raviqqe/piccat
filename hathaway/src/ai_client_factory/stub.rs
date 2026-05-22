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
    system_prompts: Mutex<Vec<String>>,
}

impl StubAiClientFactory {
    /// Creates a stub.
    pub fn new(responses: Vec<StubAiClientConversation>) -> Self {
        Self {
            responses: Mutex::new(responses.into_iter().rev().collect()),
            system_prompts: Default::default(),
        }
    }

    /// Returns recorded system prompts.
    pub async fn system_prompts(&self) -> Vec<String> {
        self.system_prompts.lock().await.clone()
    }
}

#[async_trait]
impl AiClientFactory for StubAiClientFactory {
    async fn create(
        &self,
        system_prompt: &str,
    ) -> Result<Box<dyn AiClient + Send + Sync>, AiClientError> {
        self.system_prompts.lock().await.push(system_prompt.into());

        Ok(Box::new(StubAiClient::new(
            self.responses.lock().await.pop().unwrap_or_default(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn record_no_system_prompt_initially() {
        assert!(
            StubAiClientFactory::new(vec![])
                .system_prompts()
                .await
                .is_empty(),
        );
    }

    #[tokio::test]
    async fn record_each_system_prompt_in_order() {
        let factory = StubAiClientFactory::new(vec![]);

        factory.create("first").await.unwrap();
        factory.create("second").await.unwrap();

        assert_eq!(factory.system_prompts().await, vec!["first", "second"]);
    }

    #[tokio::test]
    async fn drain_canned_conversations_in_creation_order() {
        let factory = StubAiClientFactory::new(vec![vec![], vec![]]);

        factory.create("a").await.unwrap();
        factory.create("b").await.unwrap();

        assert!(factory.responses.lock().await.is_empty());
    }
}
