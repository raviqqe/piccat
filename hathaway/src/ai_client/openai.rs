//! The OpenAI API client.

use super::{AiClientError, AiResponse, JsonAiClient, JsonToolInput, JsonToolOutput};
use crate::tool::tools;
use async_openai::{
    Client,
    config::OpenAIConfig,
    error::OpenAIError,
    types::responses::{
        CodeInterpreterTool, CodeInterpreterToolContainer, CreateResponse, EasyInputContent,
        EasyInputMessage, FunctionCallOutput, FunctionCallOutputItemParam, FunctionTool, InputItem,
        InputParam, MessageType, OutputItem, OutputMessageContent, Reasoning, ReasoningEffort,
        Response, Role, Tool, Truncation,
    },
};
use async_trait::async_trait;
use tokio::sync::Mutex;
use tracing::debug;

const CONTINUATION_PROMPT: &str = "Continue the work following the system prompt. Always call at least one tool every cycle: \
     invoke `sleep_command` to wait before reassessing, or another tool to make further progress.";

/// An AI client by the OpenAI Responses API.
pub struct OpenaiClient {
    client: Client<OpenAIConfig>,
    model: String,
    effort: Option<ReasoningEffort>,
    system_prompt: String,
    temperature: Option<f32>,
    tools: Vec<Tool>,
    previous_response_id: Mutex<Option<String>>,
}

impl OpenaiClient {
    /// Creates a client.
    pub fn new(
        api_key: String,
        model: String,
        effort: Option<ReasoningEffort>,
        system_prompt: String,
        temperature: Option<f32>,
    ) -> Self {
        Self {
            client: Client::with_config(OpenAIConfig::new().with_api_key(api_key)),
            model,
            effort,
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

        let response = self
            .client
            .responses()
            .create(CreateResponse {
                model: Some(self.model.clone()),
                reasoning: self.effort.clone().map(|effort| Reasoning {
                    effort: Some(effort),
                    summary: None,
                }),
                instructions: Some(self.system_prompt.clone()),
                input: build_input(text, outputs),
                parallel_tool_calls: Some(true),
                previous_response_id: previous_response_id.clone(),
                temperature: self.temperature,
                tools: Some(self.tools.clone()),
                truncation: Some(Truncation::Auto),
                ..Default::default()
            })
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
