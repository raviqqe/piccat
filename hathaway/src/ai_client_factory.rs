//! An AI client factory.

mod openai;
#[cfg(test)]
mod stub;

pub use self::openai::OpenaiAiClientFactory;
#[cfg(test)]
pub use self::stub::StubAiClientFactory;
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
