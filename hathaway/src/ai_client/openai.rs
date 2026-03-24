//! The OpenAI API client.

use super::AiError;
use crate::{Decision, MarketData, Order, OrderSubmission, Portfolio, ai_client::AiClient};
use async_openai::{
    Client,
    config::OpenAIConfig,
    error::OpenAIError,
    types::responses::{
        CodeInterpreterContainerAuto, CodeInterpreterTool, CodeInterpreterToolContainer,
        CreateResponse, InputParam, OutputItem, OutputMessageContent, Response, Tool,
        WebSearchTool,
    },
};
use async_trait::async_trait;
use tokio::sync::Mutex;
use tracing::debug;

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

    fn build_user_prompt(
        portfolio: &Portfolio,
        market_data: &[MarketData],
        concluded_submissions: &[(Order, OrderSubmission)],
    ) -> String {
        serde_json::json!({
            "portfolio": portfolio,
            "market_data": market_data,
            "concluded_submissions": concluded_submissions
                .iter()
                .map(|(order, submission)| serde_json::json!({
                    "order": order,
                    "result": submission.result(),
                }))
                .collect::<Vec<_>>(),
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
    async fn run(
        &self,
        portfolio: &Portfolio,
        market_data: &[MarketData],
        concluded_submissions: &[(Order, OrderSubmission)],
    ) -> Result<Decision, AiError> {
        let mut previous_response_id = self.previous_response_id.lock().await;
        let request = CreateResponse {
            model: Some(self.model.clone()),
            instructions: Some(self.system_prompt.clone()),
            input: InputParam::Text(Self::build_user_prompt(
                portfolio,
                market_data,
                concluded_submissions,
            )),
            parallel_tool_calls: Some(true),
            previous_response_id: previous_response_id.clone(),
            temperature: Some(self.temperature),
            tools: Some(vec![
                Tool::CodeInterpreter(CodeInterpreterTool {
                    container: CodeInterpreterToolContainer::Auto(
                        CodeInterpreterContainerAuto::default(),
                    ),
                }),
                Tool::WebSearch(WebSearchTool::default()),
            ]),
            // TODO Consider the background mode.
            // TODO Consider explicit reasoning.
            // TODO Use `TextResponseFormatConfiguration::JsonSchema`.
            ..Default::default()
        };

        debug!("sending analysis request");

        let response = self.client.responses().create(request).await?;

        *previous_response_id = Some(response.id.clone());

        let content = Self::extract_text(&response)
            .ok_or_else(|| AiError::Other("no text in response".into()))?;

        debug!(content, "received AI response");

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
    use crate::{Fundamentals, OrderFulfillment, OrderSide, OrderType, Position};
    use chrono::DateTime;
    use core::time::Duration;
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
            &vec![
                MarketData::new(
                    "AAPL".into(),
                    DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                        .unwrap()
                        .into(),
                )
                .with_open(Some(Decimal::new(14900, 2)))
                .with_high(Some(Decimal::new(15200, 2)))
                .with_low(Some(Decimal::new(14850, 2)))
                .with_close(Some(Decimal::new(15100, 2)))
                .with_volume(Some(1_000_000))
                .with_fundamentals(Some(
                    Fundamentals::new().with_pe_ratio(Some(Decimal::new(2850, 2))),
                )),
            ],
            &[],
        );

        assert!(message.contains("AAPL"));
        assert!(message.contains("portfolio"));
        assert!(message.contains("market_data"));
        assert!(message.contains("concluded_submissions"));
    }

    #[test]
    fn build_user_message_with_concluded_submissions() {
        let order = Order::new(
            "AAPL".into(),
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(15000, 2),
            },
            Decimal::new(10, 0),
        );
        let submission = OrderSubmission::new(order.id())
            .with_result(Ok(OrderFulfillment::new(Decimal::new(15000, 2))));

        let message = OpenAiClient::build_user_prompt(
            &Portfolio::new(Decimal::new(10_000_00, 2), vec![]),
            &[],
            &[(order, submission)],
        );

        assert!(message.contains("concluded_submissions"));
        assert!(message.contains("AAPL"));
        assert!(message.contains("result"));
    }

    #[test]
    fn deserialize_response() {
        let json = r#"{
            "actions": [
                {
                    "order": {
                        "symbol": "AAPL",
                        "side": "buy",
                        "type": {"limit": {"price": "150.00"}},
                        "quantity": "10"
                    },
                    "rationale": "Strong growth",
                    "confidence": "0.85"
                }
            ],
            "market_outlook": "Bullish",
            "risk_assessment": "Moderate risk",
            "cycle_interval": 300
        }"#;

        let decision: Decision = serde_json::from_str(json).unwrap();

        assert_eq!(decision.trade().actions().len(), 1);
        assert_eq!(decision.trade().actions()[0].order().symbol(), "AAPL");
        assert_eq!(decision.trade().market_outlook(), "Bullish");
        assert_eq!(decision.cycle_interval(), Duration::from_secs(300));
    }

    #[test]
    fn deserialize_hold_response() {
        let json = r#"{
            "actions": [],
            "market_outlook": "Stable",
            "risk_assessment": "Low",
            "cycle_interval": 3600
        }"#;

        let decision: Decision = serde_json::from_str(json).unwrap();

        assert!(decision.trade().actions().is_empty());
        assert_eq!(decision.cycle_interval(), Duration::from_secs(3600));
    }
}
