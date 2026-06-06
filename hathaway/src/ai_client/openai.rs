//! The OpenAI API client.

mod retry_config;

pub use self::retry_config::OpenaiRetryConfig;
use super::{AiClientError, AiResponse, JsonAiClient, JsonToolInput, JsonToolOutput};
use crate::tool::tools;
use async_openai::{
    Client,
    config::OpenAIConfig,
    error::OpenAIError,
    types::responses::{
        CodeInterpreterTool, CodeInterpreterToolContainer, CreateResponse, EasyInputContent,
        EasyInputMessage, FunctionCallOutput, FunctionCallOutputItemParam, FunctionTool, InputItem,
        InputParam, MessageType, OutputItem, OutputMessageContent, Response, Role, Tool,
        Truncation,
    },
};
use async_trait::async_trait;
use backoff::{ExponentialBackoff, ExponentialBackoffBuilder, future::retry_notify};
use core::time::Duration;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Meter},
};
use tokio::sync::Mutex;
use tracing::{debug, warn};

const CONTINUATION_PROMPT: &str = "Continue the work following the system prompt. Always call at least one tool every cycle: \
     invoke `sleep_command` to wait before reassessing, or another tool to make further progress.";

/// An AI client by the OpenAI Responses API.
pub struct OpenaiClient {
    client: Client<OpenAIConfig>,
    model: String,
    system_prompt: String,
    temperature: Option<f32>,
    tools: Vec<Tool>,
    previous_response_id: Mutex<Option<String>>,
    retry_config: OpenaiRetryConfig,
    retries: Counter<u64>,
}

impl OpenaiClient {
    /// Creates a client.
    pub fn new(
        api_key: String,
        model: String,
        system_prompt: String,
        temperature: Option<f32>,
        retry_config: OpenaiRetryConfig,
        meter: &Meter,
    ) -> Self {
        Self {
            // Disable the built-in backoff. It is also buggy.
            client: Client::with_config(OpenAIConfig::new().with_api_key(api_key)).with_backoff(
                ExponentialBackoffBuilder::new()
                    .with_max_elapsed_time(Some(Duration::ZERO))
                    .build(),
            ),
            model,
            system_prompt,
            temperature,
            tools: [
                Tool::CodeInterpreter(CodeInterpreterTool {
                    container: CodeInterpreterToolContainer::Auto(Default::default()),
                }),
                Tool::WebSearch(Default::default()),
            ]
            .into_iter()
            .chain(tools().into_iter().map(Into::into))
            .collect(),
            previous_response_id: Default::default(),
            retry_config,
            retries: meter.u64_counter("ai_client.retries").build(),
        }
    }

    fn extract_tool_inputs(response: &Response) -> Vec<JsonToolInput> {
        response
            .output
            .iter()
            .filter_map(|item| match item {
                OutputItem::FunctionCall(call) => Some(JsonToolInput::new(
                    call.call_id.clone(),
                    call.name.clone(),
                    call.arguments.clone(),
                )),
                OutputItem::ApplyPatchCall(_)
                | OutputItem::ApplyPatchCallOutput(_)
                | OutputItem::CodeInterpreterCall(_)
                | OutputItem::Compaction(_)
                | OutputItem::ComputerCall(_)
                | OutputItem::ComputerCallOutput(_)
                | OutputItem::CustomToolCall(_)
                | OutputItem::CustomToolCallOutput(_)
                | OutputItem::FileSearchCall(_)
                | OutputItem::FunctionCallOutput(_)
                | OutputItem::ImageGenerationCall(_)
                | OutputItem::LocalShellCall(_)
                | OutputItem::McpApprovalRequest(_)
                | OutputItem::McpCall(_)
                | OutputItem::McpListTools(_)
                | OutputItem::Message(_)
                | OutputItem::Reasoning(_)
                | OutputItem::ShellCall(_)
                | OutputItem::ShellCallOutput(_)
                | OutputItem::ToolSearchCall(_)
                | OutputItem::ToolSearchOutput(_)
                | OutputItem::WebSearchCall(_) => None,
            })
            .collect()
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
impl JsonAiClient for OpenaiClient {
    async fn send(
        &self,
        text: &str,
        outputs: &[JsonToolOutput],
    ) -> Result<AiResponse<JsonToolInput>, AiClientError> {
        let mut previous_response_id = self.previous_response_id.lock().await;

        debug!("sending request to AI");

        let response = retry_notify(
            ExponentialBackoff::from(self.retry_config.clone()),
            || async {
                self.client
                    .responses()
                    .create(CreateResponse {
                        model: Some(self.model.clone()),
                        instructions: Some(self.system_prompt.clone()),
                        input: build_input(text, outputs),
                        parallel_tool_calls: Some(true),
                        previous_response_id: previous_response_id.clone(),
                        temperature: self.temperature,
                        tools: Some(self.tools.clone()),
                        truncation: Some(Truncation::Auto),
                        ..Default::default()
                    })
                    .await
                    .map_err(|error| {
                        if is_transient(&error) {
                            backoff::Error::transient(error)
                        } else {
                            backoff::Error::permanent(error)
                        }
                    })
            },
            |error, delay| {
                self.retries
                    .add(1, &[KeyValue::new("model", self.model.clone())]);
                warn!(%error, ?delay, "retrying OpenAI request after transient error");
            },
        )
        .await?;

        *previous_response_id = Some(response.id.clone());

        let response = AiResponse::new(
            Self::extract_text(&response),
            Self::extract_tool_inputs(&response),
        );

        debug!(inputs = response.inputs().len(), "received AI response");

        Ok(response)
    }
}

fn build_input(text: &str, outputs: &[JsonToolOutput]) -> InputParam {
    if outputs.is_empty() && text.is_empty() {
        return InputParam::Text(CONTINUATION_PROMPT.into());
    }

    InputParam::Items(
        outputs
            .iter()
            .map(|output| {
                InputItem::Item(
                    FunctionCallOutputItemParam {
                        call_id: output.id().into(),
                        output: FunctionCallOutput::Text(output.value().into()),
                        id: None,
                        status: None,
                    }
                    .into(),
                )
            })
            .chain((!text.is_empty()).then(|| {
                InputItem::EasyMessage(EasyInputMessage {
                    r#type: MessageType::default(),
                    role: Role::User,
                    content: EasyInputContent::Text(text.into()),
                    phase: None,
                })
            }))
            .collect(),
    )
}

const fn is_transient(error: &OpenAIError) -> bool {
    match error {
        OpenAIError::Reqwest(_) => true,
        OpenAIError::ApiError(error) => error.r#type.is_none(),
        _ => false,
    }
}

impl From<OpenAIError> for AiClientError {
    fn from(error: OpenAIError) -> Self {
        Self::new(error)
    }
}

impl From<crate::tool::Tool> for Tool {
    fn from(tool: crate::tool::Tool) -> Self {
        let (name, description, parameters) = tool.into_parts();

        Self::Function(FunctionTool {
            name: name.into(),
            description: Some(description.into()),
            parameters,
            strict: None,
            defer_loading: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_openai::error::ApiError;

    mod is_transient {
        use super::*;

        fn api_error(r#type: Option<&str>) -> OpenAIError {
            OpenAIError::ApiError(ApiError {
                message: "boom".into(),
                r#type: r#type.map(Into::into),
                param: None,
                code: None,
            })
        }

        #[test]
        fn retry_server_error() {
            assert!(is_transient(&api_error(None)));
        }

        #[test]
        fn give_up_on_client_error() {
            assert!(!is_transient(&api_error(Some("invalid_request_error"))));
        }

        #[test]
        fn give_up_on_rate_limit() {
            assert!(!is_transient(&api_error(Some("rate_limit_exceeded"))));
        }

        #[test]
        fn give_up_on_deserialization_error() {
            assert!(!is_transient(&OpenAIError::JSONDeserialize(
                serde_json::from_str::<u8>("\"x\"").unwrap_err(),
                "\"x\"".into(),
            )));
        }

        #[test]
        fn give_up_on_invalid_argument() {
            assert!(!is_transient(&OpenAIError::InvalidArgument("bad".into())));
        }
    }
}
