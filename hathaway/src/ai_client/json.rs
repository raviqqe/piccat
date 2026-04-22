//! A JSON AI client.

mod input;
mod output;

pub use self::{input::JsonToolInput, output::JsonToolOutput};
use super::{AiClientError, AiResponse};
use async_trait::async_trait;

/// A JSON AI client.
#[async_trait]
pub trait JsonAiClient {
    /// Sends outputs and receives a response.
    async fn send(
        &self,
        outputs: &[JsonToolOutput],
    ) -> Result<AiResponse<JsonToolInput>, AiClientError>;
}
