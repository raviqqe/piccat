//! An AI client.

mod error;
mod json;
mod json_adapter;
mod openai;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubAiClient;
pub use self::{
    error::AiClientError,
    json::{JsonAiClient, JsonToolInput, JsonToolOutput},
    json_adapter::JsonAiClientAdapter,
    openai::OpenaiClient,
};
use crate::tool::{ToolCall, ToolInput, ToolOutput};
use async_trait::async_trait;

/// An AI client.
#[async_trait]
pub trait AiClient {
    /// Sends outputs and receives inputs.
    async fn send(
        &self,
        outputs: &[ToolCall<ToolOutput>],
    ) -> Result<Vec<ToolCall<ToolInput>>, AiClientError>;
}
