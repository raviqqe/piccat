//! A JSON AI client.

mod input;
mod output;

pub use self::{input::JsonToolInput, output::JsonToolOutput};
use super::AiClientError;
use async_trait::async_trait;

/// A JSON AI client.
#[async_trait]
pub trait JsonAiClient {
    /// Sends outputs and receives inputs.
    async fn send(&self, outputs: &[JsonToolOutput]) -> Result<Vec<JsonToolInput>, AiClientError>;
}
