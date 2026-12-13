//! An AI client factory by Claude.

use super::AiClientFactory;
use crate::ai_client::{AiClient, AiClientError, ClaudeClient, JsonAiClientAdapter};
use alloc::{boxed::Box, string::String};
use async_trait::async_trait;

/// An AI client factory by the Claude Messages API.
pub struct ClaudeAiClientFactory {
    api_key: String,
    model: String,
    temperature: Option<f32>,
    max_tokens: u32,
}

impl ClaudeAiClientFactory {
    /// Creates an AI client factory.
    pub const fn new(
        api_key: String,
        model: String,
        temperature: Option<f32>,
        max_tokens: u32,
    ) -> Self {
        Self {
            api_key,
            model,
            temperature,
            max_tokens,
        }
    }
}

#[async_trait]
impl AiClientFactory for ClaudeAiClientFactory {
    async fn create(
        &self,
        system_prompt: &str,
    ) -> Result<Box<dyn AiClient + Send + Sync>, AiClientError> {
        Ok(Box::new(JsonAiClientAdapter::new(Box::new(
            ClaudeClient::new(
                self.api_key.clone(),
                self.model.clone(),
                system_prompt.into(),
                self.temperature,
                self.max_tokens,
            ),
        ))))
    }
}
