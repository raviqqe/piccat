//! An AI client.

#[cfg(feature = "claude")]
mod claude;
mod error;
mod json;
mod json_adapter;
mod openai;
mod response;
#[cfg(test)]
mod stub;

#[cfg(feature = "claude")]
pub use self::claude::ClaudeClient;
#[cfg(test)]
pub use self::stub::StubAiClient;
pub use self::{
    error::AiClientError,
    json::{JsonAiClient, JsonToolInput, JsonToolOutput},
    json_adapter::JsonAiClientAdapter,
    openai::{OpenaiClient, OpenaiRetryConfig},
    response::AiResponse,
};
use crate::tool::{ToolCall, ToolInput, ToolOutput};
use async_trait::async_trait;

/// An AI client.
#[async_trait]
pub trait AiClient {
    /// Sends a request.
    async fn send(
        &self,
        text: &str,
        outputs: &[ToolCall<ToolOutput>],
    ) -> Result<AiResponse<ToolCall<ToolInput>>, AiClientError>;
}
