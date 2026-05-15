//! A sub-AI client backed by the OpenAI Responses API.

use super::{SubAiClient, SubAiClientError};
use async_openai::{
    Client,
    config::OpenAIConfig,
    error::OpenAIError,
    types::responses::{
        CreateResponse, InputParam, OutputItem, OutputMessageContent, Response, Truncation,
    },
};
use async_trait::async_trait;
use tracing::debug;

/// A sub-AI client by the OpenAI Responses API.
pub struct OpenaiSubAiClient {
    client: Client<OpenAIConfig>,
    model: String,
    system_prompt: String,
    temperature: Option<f32>,
}

impl OpenaiSubAiClient {
    /// Creates a sub-AI client.
    pub fn new(
        api_key: String,
        model: String,
        system_prompt: String,
        temperature: Option<f32>,
    ) -> Self {
        Self {
            client: Client::with_config(OpenAIConfig::new().with_api_key(api_key)),
            model,
            system_prompt,
            temperature,
        }
    }

    fn extract_text(response: &Response) -> String {
        response
            .output
            .iter()
            .filter_map(|item| match item {
                OutputItem::Message(message) => {
                    Some(message.content.iter().map(|content| match content {
                        OutputMessageContent::OutputText(text) => text.text.as_str(),
                        OutputMessageContent::Refusal(refusal) => refusal.refusal.as_str(),
                    }))
                }
                OutputItem::ApplyPatchCall(_)
                | OutputItem::ApplyPatchCallOutput(_)
                | OutputItem::CodeInterpreterCall(_)
                | OutputItem::Compaction(_)
                | OutputItem::ComputerCall(_)
                | OutputItem::ComputerCallOutput(_)
                | OutputItem::CustomToolCall(_)
                | OutputItem::CustomToolCallOutput(_)
                | OutputItem::FileSearchCall(_)
                | OutputItem::FunctionCall(_)
                | OutputItem::FunctionCallOutput(_)
                | OutputItem::ImageGenerationCall(_)
                | OutputItem::LocalShellCall(_)
                | OutputItem::McpApprovalRequest(_)
                | OutputItem::McpCall(_)
                | OutputItem::McpListTools(_)
                | OutputItem::Reasoning(_)
                | OutputItem::ShellCall(_)
                | OutputItem::ShellCallOutput(_)
                | OutputItem::ToolSearchCall(_)
                | OutputItem::ToolSearchOutput(_)
                | OutputItem::WebSearchCall(_) => None,
            })
            .flatten()
            .collect()
    }
}

#[async_trait]
impl SubAiClient for OpenaiSubAiClient {
    async fn run(&self, prompt: &str) -> Result<String, SubAiClientError> {
        debug!("dispatching sub-AI task");

        let answer = Self::extract_text(
            &self
                .client
                .responses()
                .create(CreateResponse {
                    model: Some(self.model.clone()),
                    instructions: Some(self.system_prompt.clone()),
                    input: InputParam::Text(prompt.into()),
                    temperature: self.temperature,
                    truncation: Some(Truncation::Auto),
                    ..Default::default()
                })
                .await?,
        );

        if answer.is_empty() {
            return Err(SubAiClientError::new("empty sub-AI answer"));
        }

        Ok(answer)
    }
}

impl From<OpenAIError> for SubAiClientError {
    fn from(error: OpenAIError) -> Self {
        Self::new(error)
    }
}
