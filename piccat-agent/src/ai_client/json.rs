//! A JSON AI client.

mod input;
mod output;

pub use self::{input::JsonToolInput, output::JsonToolOutput};
use super::{AiClientError, AiResponse};
use async_trait::async_trait;

/// A JSON AI client.
#[async_trait]
pub trait JsonAiClient {
    /// Sends a request.
    async fn send(
        &self,
        text: &str,
        outputs: &[JsonToolOutput],
    ) -> Result<AiResponse<JsonToolInput>, AiClientError>;
}
