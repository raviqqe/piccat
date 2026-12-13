//! An AI client factory.

#[cfg(feature = "claude")]
mod claude;
mod openai;
#[cfg(test)]
mod stub;

#[cfg(feature = "claude")]
pub use self::claude::ClaudeAiClientFactory;
pub use self::openai::OpenaiAiClientFactory;
use crate::ai_client::{AiClient, AiClientError};
use async_trait::async_trait;

/// An AI client factory.
#[async_trait]
pub trait AiClientFactory {
    /// Creates an AI client.
    async fn create(
        &self,
        system_prompt: &str,
    ) -> Result<Box<dyn AiClient + Send + Sync>, AiClientError>;
}
