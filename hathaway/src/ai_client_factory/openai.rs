//! An AI client factory by OpenAI.

use super::AiClientFactory;
use crate::ai_client::{AiClient, AiClientError, JsonAiClientAdapter, OpenaiClient};
use async_trait::async_trait;

/// An AI client factory by the OpenAI Responses API.
pub struct OpenaiAiClientFactory {
    api_key: String,
    model: String,
    // TODO Inject system prompts dynamically.
    system_prompt: String,
    temperature: Option<f32>,
}

impl OpenaiAiClientFactory {
    /// Creates an AI client factory.
    pub const fn new(
        api_key: String,
        model: String,
        system_prompt: String,
        temperature: Option<f32>,
    ) -> Self {
        Self {
            api_key,
            model,
            system_prompt,
            temperature,
        }
    }
}

#[async_trait]
impl AiClientFactory for OpenaiAiClientFactory {
    async fn create(&self) -> Result<Box<dyn AiClient + Send + Sync>, AiClientError> {
        Ok(Box::new(JsonAiClientAdapter::new(Box::new(
            OpenaiClient::new(
                self.api_key.clone(),
                self.model.clone(),
                self.system_prompt.clone(),
                self.temperature,
            ),
        ))))
    }
}
