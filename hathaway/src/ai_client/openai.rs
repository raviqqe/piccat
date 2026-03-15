//! The OpenAI API client.

use super::AiError;
use crate::{MarketData, Portfolio, TradeDecision, ai_client::AiClient};
use async_openai::{
    Client,
    config::OpenAIConfig,
    error::OpenAIError,
    types::responses::{CreateResponse, InputParam, OutputItem, OutputMessageContent, Response},
};
use async_trait::async_trait;
use log::debug;
use tokio::sync::Mutex;

/// An AI client backed by the OpenAI Responses API.
pub struct OpenAiClient {
    client: Client<OpenAIConfig>,
    model: String,
    system_prompt: String,
    temperature: f32,
    previous_response_id: Mutex<Option<String>>,
}

impl OpenAiClient {
    /// Creates a client.
    pub fn new(api_key: String, model: String, system_prompt: String, temperature: f32) -> Self {
        Self {
            client: Client::with_config(OpenAIConfig::new().with_api_key(api_key)),
            model,
            system_prompt,
            temperature,
            previous_response_id: Default::default(),
        }
    }

    fn build_user_prompt(portfolio: &Portfolio, market_data: &[MarketData]) -> String {
        serde_json::json!({
            "portfolio": portfolio,
            "market_data": market_data,
        })
        .to_string()
    }

    fn extract_text(response: &Response) -> Option<&str> {
        response.output.iter().find_map(|item| match item {
            OutputItem::Message(message) => {
                message.content.iter().find_map(|content| match content {
                    OutputMessageContent::OutputText(text) => Some(text.text.as_str()),
                    OutputMessageContent::Refusal(_) => None,
                })
            }
            // TODO Support other actions.
            OutputItem::ApplyPatchCall(_)
            | OutputItem::ApplyPatchCallOutput(_)
            | OutputItem::CodeInterpreterCall(_)
            | OutputItem::Compaction(_)
            | OutputItem::ComputerCall(_)
            | OutputItem::CustomToolCall(_)
            | OutputItem::FileSearchCall(_)
            | OutputItem::FunctionCall(_)
            | OutputItem::ImageGenerationCall(_)
            | OutputItem::LocalShellCall(_)
            | OutputItem::McpApprovalRequest(_)
            | OutputItem::McpCall(_)
            | OutputItem::McpListTools(_)
            | OutputItem::Reasoning(_)
            | OutputItem::ShellCall(_)
            | OutputItem::ShellCallOutput(_)
            | OutputItem::WebSearchCall(_) => None,
        })
    }
}

#[async_trait]
impl AiClient for OpenAiClient {
    async fn analyze(
        &self,
        portfolio: &Portfolio,
        market_data: &[MarketData],
    ) -> Result<TradeDecision, AiError> {
        let mut previous_response_id = self.previous_response_id.lock().await;
        let request = CreateResponse {
            model: Some(self.model.clone()),
            instructions: Some(self.system_prompt.clone()),
            input: InputParam::Text(Self::build_user_prompt(portfolio, market_data)),
            temperature: Some(self.temperature),
            previous_response_id: previous_response_id.clone(),
            ..Default::default()
        };

        debug!("sending analysis request to OpenAI");

        let response = self.client.responses().create(request).await?;

        *previous_response_id = Some(response.id.clone());

        let content = Self::extract_text(&response)
            .ok_or_else(|| AiError::Other("no text in response".into()))?;

        debug!("received AI response: {content}");

        Ok(serde_json::from_str(content)?)
    }
}

impl From<OpenAIError> for AiError {
    fn from(error: OpenAIError) -> Self {
        match error {
            OpenAIError::JSONDeserialize(_, _) => Self::Other(error.to_string()),
            OpenAIError::ApiError(_)
            | OpenAIError::FileSaveError(_)
            | OpenAIError::FileReadError(_)
            | OpenAIError::InvalidArgument(_)
            | OpenAIError::Reqwest(_)
            | OpenAIError::StreamError(_) => Self::Other(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Fundamentals, Position};
    use chrono::DateTime;
    use rust_decimal::Decimal;

    #[test]
    fn build_user_message() {
        let message = OpenAiClient::build_user_prompt(
            &Portfolio::new(
                Decimal::new(10_000_00, 2),
                vec![Position::new(
                    "AAPL".into(),
                    Decimal::new(10, 0),
                    Decimal::new(15000, 2),
                )],
            ),
            &vec![MarketData::new(
                "AAPL".into(),
                Decimal::new(14900, 2),
                Decimal::new(15200, 2),
                Decimal::new(14850, 2),
                Decimal::new(15100, 2),
                1_000_000,
                DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                    .unwrap()
                    .into(),
                Some(Fundamentals::new().set_pe_ratio(Decimal::new(2850, 2))),
            )],
        );

        assert!(message.contains("AAPL"));
        assert!(message.contains("portfolio"));
        assert!(message.contains("market_data"));
    }
}
