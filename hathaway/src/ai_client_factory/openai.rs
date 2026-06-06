//! An AI client factory by OpenAI.

use super::AiClientFactory;
use crate::ai_client::{
    AiClient, AiClientError, JsonAiClientAdapter, OpenaiClient, OpenaiRetryConfig,
};
use async_trait::async_trait;
use opentelemetry::metrics::Meter;

/// An AI client factory by the OpenAI Responses API.
pub struct OpenaiAiClientFactory {
    api_key: String,
    model: String,
    temperature: Option<f32>,
    retry_config: OpenaiRetryConfig,
    meter: Meter,
}

impl OpenaiAiClientFactory {
    /// Creates an AI client factory.
    pub fn new(
        api_key: String,
        model: String,
        temperature: Option<f32>,
        retry_config: OpenaiRetryConfig,
        meter: &Meter,
    ) -> Self {
        Self {
            api_key,
            model,
            temperature,
            retry_config,
            meter: meter.clone(),
        }
    }
}

#[async_trait]
impl AiClientFactory for OpenaiAiClientFactory {
    async fn create(
        &self,
        system_prompt: &str,
    ) -> Result<Box<dyn AiClient + Send + Sync>, AiClientError> {
        Ok(Box::new(JsonAiClientAdapter::new(Box::new(
            OpenaiClient::new(
                self.api_key.clone(),
                self.model.clone(),
                system_prompt.into(),
                self.temperature,
                self.retry_config.clone(),
                &self.meter,
            ),
        ))))
    }
}
