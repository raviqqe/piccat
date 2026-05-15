//! A sub-AI client.

mod error;
mod openai;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubSubAiClient;
pub use self::{error::SubAiClientError, openai::OpenaiSubAiClient};
use async_trait::async_trait;

/// A sub-AI client.
#[async_trait]
pub trait SubAiClient {
    /// Runs a sub-AI.
    async fn run(&self, prompt: &str) -> Result<String, SubAiClientError>;
}
