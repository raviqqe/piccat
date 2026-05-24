//! An AI client by the Claude Messages API.

mod content_block;
mod text_block;
mod tool_use_block;

use self::content_block::ContentBlock;
use super::{AiClientError, AiResponse, JsonAiClient, JsonToolInput, JsonToolOutput};
use crate::tool::{Tool, tools};
use alloc::{
    borrow::ToOwned,
    format,
    string::{String, ToString},
    vec::Vec,
};
use async_trait::async_trait;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tracing::debug;

const API_URL: &str = "https://api.anthropic.com/v1/messages";
const ANTHROPIC_VERSION: &str = "2023-06-01";
const CONTINUATION_PROMPT: &str = "Continue the work following the system prompt. Always call at least one tool every cycle: \
     invoke `sleep_command` to wait before reassessing, or another tool to make further progress.";
const MAX_HISTORY_MESSAGES: usize = 64;
const MAX_ERROR_BODY_SIZE: usize = 64;
const TRUNCATION_NOTICE: &str = "(prior context truncated)";

/// An AI client by the Claude Messages API.
pub struct ClaudeClient {
    client: Client,
    api_key: String,
    model: String,
    system_prompt: String,
    temperature: Option<f32>,
    max_tokens: u32,
    tools: Vec<Value>,
    messages: Mutex<Vec<Value>>,
}

impl ClaudeClient {
    /// Creates a client.
    pub fn new(
        api_key: String,
        model: String,
        system_prompt: String,
        temperature: Option<f32>,
        max_tokens: u32,
    ) -> Self {
        Self {
            client: Client::new(),
            api_key,
            model,
            system_prompt,
            temperature,
            max_tokens,
            tools: tools().into_iter().map(tool_to_anthropic).collect(),
            messages: Mutex::default(),
        }
    }
}

#[async_trait]
impl JsonAiClient for ClaudeClient {
    async fn send(
        &self,
        text: &str,
        outputs: &[JsonToolOutput],
    ) -> Result<AiResponse<JsonToolInput>, AiClientError> {
        let mut history = self.messages.lock().await;
        let user_message = build_user_message(text, outputs);
        let messages = history
            .iter()
            .chain(core::iter::once(&user_message))
            .cloned()
            .collect::<Vec<_>>();

        debug!("sending request to Claude");

        let response = self
            .client
            .post(API_URL)
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header("content-type", "application/json")
            .json(&build_request_body(
                &self.model,
                &self.system_prompt,
                self.max_tokens,
                self.temperature,
                &self.tools,
                &messages,
            ))
            .send()
            .await?;

        let status = response.status();
        let body = response.text().await?;

        if !status.is_success() {
            return Err(AiClientError::new(format_api_error(status, &body)));
        }

        let parsed = serde_json::from_str::<ClaudeResponse>(&body)?;
        let (text, inputs) = parse_response_content(&parsed.content)?;

        history.push(user_message);
        history.push(json!({
            "role": "assistant",
            "content": parsed.content,
        }));
        trim_history(&mut history);

        debug!(inputs = inputs.len(), "received Claude response");

        Ok(AiResponse::new(text, inputs))
    }
}

#[derive(Deserialize)]
struct ClaudeResponse {
    content: Vec<Value>,
}

#[derive(Deserialize)]
struct ApiErrorEnvelope {
    error: ApiError,
}

#[derive(Deserialize)]
struct ApiError {
    r#type: String,
    message: String,
}

fn build_user_message(text: &str, outputs: &[JsonToolOutput]) -> Value {
    if outputs.is_empty() && text.is_empty() {
        return json!({
            "role": "user",
            "content": [{"type": "text", "text": CONTINUATION_PROMPT}],
        });
    }

    json!({
        "role": "user",
        "content": outputs
            .iter()
            .map(|output| json!({
                "type": "tool_result",
                "tool_use_id": output.id(),
                "content": output.value(),
            }))
            .chain((!text.is_empty()).then(|| json!({"type": "text", "text": text})))
            .collect::<Vec<_>>(),
    })
}

fn build_request_body(
    model: &str,
    system_prompt: &str,
    max_tokens: u32,
    temperature: Option<f32>,
    tools: &[Value],
    messages: &[Value],
) -> Value {
    let mut body = json!({
        "model": model,
        "max_tokens": max_tokens,
        "system": [{
            "type": "text",
            "text": system_prompt,
            "cache_control": {"type": "ephemeral"},
        }],
        "tools": tools,
        "messages": messages,
    });

    if let Some(temperature) = temperature {
        body["temperature"] = json!(temperature);
    }

    body
}

fn parse_response_content(
    content: &[Value],
) -> Result<(String, Vec<JsonToolInput>), AiClientError> {
    let mut text = String::new();
    let mut inputs = Vec::new();

    for block in content {
        match serde_json::from_value::<ContentBlock>(block.clone())? {
            ContentBlock::Text(text_block) => text.push_str(text_block.text()),
            ContentBlock::ToolUse(tool_use) => inputs.push(JsonToolInput::new(
                tool_use.id().to_owned(),
                tool_use.name().to_owned(),
                tool_use.input().to_string(),
            )),
            ContentBlock::Unknown => {}
        }
    }

    Ok((text, inputs))
}

fn trim_history(history: &mut Vec<Value>) {
    if history.len() <= MAX_HISTORY_MESSAGES {
        return;
    }

    history.drain(..(history.len() - MAX_HISTORY_MESSAGES).next_multiple_of(2));

    let Some(content) = history
        .first_mut()
        .and_then(|message| message.get_mut("content"))
        .and_then(Value::as_array_mut)
    else {
        return;
    };

    content.retain(|block| block.get("type").and_then(Value::as_str) != Some("tool_result"));

    if content.is_empty() {
        content.push(json!({"type": "text", "text": TRUNCATION_NOTICE}));
    }
}

fn format_api_error(status: reqwest::StatusCode, body: &str) -> String {
    format!(
        "Claude API error {status}{}",
        serde_json::from_str::<ApiErrorEnvelope>(body).map_or_else(
            |_| format!(": {}", body.get(..MAX_ERROR_BODY_SIZE).unwrap_or(body)),
            |envelope| {
                format!(
                    " (type: {}): {}",
                    envelope.error.r#type, envelope.error.message,
                )
            }
        )
    )
}

fn tool_to_anthropic(tool: Tool) -> Value {
    let (name, description, parameters) = tool.into_parts();

    json!({
        "name": name,
        "description": description,
        "input_schema": parameters.unwrap_or_else(|| json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false,
        })),
    })
}

impl From<reqwest::Error> for AiClientError {
    fn from(error: reqwest::Error) -> Self {
        Self::new(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod build_user_message {
        use super::*;

        #[test]
        fn use_continuation_prompt_when_no_text_and_no_outputs() {
            assert_eq!(
                build_user_message("", &[]),
                json!({
                    "role": "user",
                    "content": [{"type": "text", "text": CONTINUATION_PROMPT}],
                }),
            );
        }

        #[test]
        fn include_text_only() {
            assert_eq!(
                build_user_message("hello", &[]),
                json!({
                    "role": "user",
                    "content": [{"type": "text", "text": "hello"}],
                }),
            );
        }

        #[test]
        fn include_outputs_only() {
            assert_eq!(
                build_user_message(
                    "",
                    &[JsonToolOutput::new("call-1".into(), "{\"ok\":1}".into())],
                ),
                json!({
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": "call-1",
                        "content": "{\"ok\":1}",
                    }],
                }),
            );
        }

        #[test]
        fn include_outputs_then_text() {
            assert_eq!(
                build_user_message(
                    "follow up",
                    &[JsonToolOutput::new("call-1".into(), "{}".into())],
                ),
                json!({
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "call-1",
                            "content": "{}",
                        },
                        {"type": "text", "text": "follow up"},
                    ],
                }),
            );
        }
    }

    mod build_request_body {
        use super::*;

        #[test]
        fn build_minimal_body() {
            let body = build_request_body("claude-opus-4-7", "be useful", 4096, None, &[], &[]);

            assert_eq!(body["model"], json!("claude-opus-4-7"));
            assert_eq!(body["max_tokens"], json!(4096));
            assert_eq!(body["messages"], json!([]));
            assert_eq!(body["tools"], json!([]));
            assert!(body.get("temperature").is_none());
        }

        #[test]
        fn include_temperature_when_provided() {
            let body =
                build_request_body("claude-sonnet-4-6", "be useful", 4096, Some(0.5), &[], &[]);

            assert_eq!(body["temperature"], json!(0.5));
        }

        #[test]
        fn cache_system_prompt() {
            assert_eq!(
                build_request_body("claude-opus-4-7", "instructions", 1024, None, &[], &[])["system"],
                json!([{
                    "type": "text",
                    "text": "instructions",
                    "cache_control": {"type": "ephemeral"},
                }]),
            );
        }

        #[test]
        fn pass_through_messages_and_tools() {
            let body = build_request_body(
                "claude-opus-4-7",
                "x",
                1024,
                None,
                &[json!({"name": "t"})],
                &[json!({"role": "user", "content": []})],
            );

            assert_eq!(body["tools"], json!([{"name": "t"}]));
            assert_eq!(body["messages"], json!([{"role": "user", "content": []}]));
        }
    }

    mod parse_response_content {
        use super::*;

        #[test]
        fn extract_text_blocks() {
            let (text, inputs) = parse_response_content(&[
                json!({"type": "text", "text": "hello "}),
                json!({"type": "text", "text": "world"}),
            ])
            .unwrap();

            assert_eq!(text, "hello world");
            assert!(inputs.is_empty());
        }

        #[test]
        fn extract_tool_use_blocks() {
            let (text, inputs) = parse_response_content(&[json!({
                "type": "tool_use",
                "id": "tool_use_1",
                "name": "portfolio_query",
                "input": {},
            })])
            .unwrap();

            assert!(text.is_empty());
            assert_eq!(inputs.len(), 1);
            assert_eq!(inputs[0].id(), "tool_use_1");
            assert_eq!(inputs[0].name(), "portfolio_query");
            assert_eq!(inputs[0].arguments(), "{}");
        }

        #[test]
        fn extract_text_and_tool_use_together() {
            let (text, inputs) = parse_response_content(&[
                json!({"type": "text", "text": "checking the portfolio"}),
                json!({
                    "type": "tool_use",
                    "id": "tool_use_1",
                    "name": "portfolio_query",
                    "input": {"limit": 5},
                }),
            ])
            .unwrap();

            assert_eq!(text, "checking the portfolio");
            assert_eq!(inputs.len(), 1);
            assert_eq!(inputs[0].arguments(), "{\"limit\":5}");
        }

        #[test]
        fn ignore_thinking_blocks() {
            let (text, inputs) = parse_response_content(&[
                json!({"type": "thinking", "thinking": "reasoning..."}),
                json!({"type": "text", "text": "final answer"}),
            ])
            .unwrap();

            assert_eq!(text, "final answer");
            assert!(inputs.is_empty());
        }

        #[test]
        fn fail_on_tool_use_with_missing_id() {
            assert!(
                parse_response_content(&[json!({
                    "type": "tool_use",
                    "name": "incomplete",
                    "input": {},
                })])
                .is_err()
            );
        }

        #[test]
        fn fail_on_tool_use_with_missing_name() {
            assert!(
                parse_response_content(&[json!({
                    "type": "tool_use",
                    "id": "tool_use_1",
                    "input": {},
                })])
                .is_err()
            );
        }

        #[test]
        fn fail_on_tool_use_with_missing_input() {
            assert!(
                parse_response_content(&[json!({
                    "type": "tool_use",
                    "id": "tool_use_1",
                    "name": "incomplete",
                })])
                .is_err()
            );
        }

        #[test]
        fn fail_on_text_block_with_missing_text() {
            assert!(parse_response_content(&[json!({"type": "text"})]).is_err());
        }
    }

    mod format_api_error {
        use super::*;
        use reqwest::StatusCode;

        #[test]
        fn extract_structured_error_envelope() {
            assert_eq!(
                format_api_error(
                    StatusCode::BAD_REQUEST,
                    r#"{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens too large"}}"#,
                ),
                "Claude API error 400 Bad Request (type: invalid_request_error): max_tokens too large",
            );
        }

        #[test]
        fn fall_back_to_raw_body_when_not_parseable() {
            assert_eq!(
                format_api_error(StatusCode::BAD_GATEWAY, "upstream timed out"),
                "Claude API error 502 Bad Gateway: upstream timed out",
            );
        }

        #[test]
        fn truncate_long_raw_body() {
            let body = "x".repeat(MAX_ERROR_BODY_SIZE * 2);

            assert_eq!(
                format_api_error(StatusCode::INTERNAL_SERVER_ERROR, &body),
                format!(
                    "Claude API error 500 Internal Server Error: {}",
                    "x".repeat(MAX_ERROR_BODY_SIZE),
                ),
            );
        }
    }

    mod trim_history {
        use super::*;

        fn user_text(text: &str) -> Value {
            json!({"role": "user", "content": [{"type": "text", "text": text}]})
        }

        fn user_tool_result(id: &str, value: &str) -> Value {
            json!({
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": id, "content": value}],
            })
        }

        fn assistant(text: &str) -> Value {
            json!({"role": "assistant", "content": [{"type": "text", "text": text}]})
        }

        #[test]
        fn keep_history_under_bound() {
            let mut history = vec![user_text("hi"), assistant("hello")];
            let expected = history.clone();

            trim_history(&mut history);

            assert_eq!(history, expected);
        }

        #[test]
        fn drop_oldest_exchange_when_over_bound() {
            let mut history = (0..=MAX_HISTORY_MESSAGES / 2)
                .flat_map(|index| {
                    [
                        user_text(&format!("u{index}")),
                        assistant(&format!("a{index}")),
                    ]
                })
                .collect::<Vec<_>>();

            trim_history(&mut history);

            assert_eq!(history.len(), MAX_HISTORY_MESSAGES);
            assert_eq!(history[0], user_text("u1"));
        }

        #[test]
        fn strip_orphaned_tool_results_from_new_front() {
            let mut history = [user_text("seed"), assistant("initial")]
                .into_iter()
                .chain((0..MAX_HISTORY_MESSAGES / 2).flat_map(|index| {
                    [
                        user_tool_result("call", &format!("r{index}")),
                        assistant(&format!("a{index}")),
                    ]
                }))
                .collect::<Vec<_>>();

            trim_history(&mut history);

            assert_eq!(history.len(), MAX_HISTORY_MESSAGES);
            assert_eq!(
                history[0],
                json!({
                    "role": "user",
                    "content": [{"type": "text", "text": TRUNCATION_NOTICE}],
                }),
            );
        }

        #[test]
        fn keep_text_alongside_stripped_tool_results() {
            let mut history = [user_text("seed"), assistant("initial")]
                .into_iter()
                .chain((0..MAX_HISTORY_MESSAGES / 2).flat_map(|index| {
                    [
                        json!({
                            "role": "user",
                            "content": [
                                {"type": "tool_result", "tool_use_id": "call", "content": "r"},
                                {"type": "text", "text": "follow up"},
                            ],
                        }),
                        assistant(&format!("a{index}")),
                    ]
                }))
                .collect::<Vec<_>>();

            trim_history(&mut history);

            assert_eq!(
                history[0],
                json!({
                    "role": "user",
                    "content": [{"type": "text", "text": "follow up"}],
                }),
            );
        }
    }

    mod tool_to_anthropic {
        use super::*;

        fn find_tool(name: &str) -> Tool {
            tools()
                .into_iter()
                .find(|tool| tool.name() == name)
                .expect("tool exists")
        }

        #[test]
        fn convert_tool_with_parameters() {
            let value = tool_to_anthropic(find_tool("contract_search_query"));

            assert_eq!(value["name"], json!("contract_search_query"));
            assert!(value["description"].as_str().is_some());
            assert_eq!(value["input_schema"]["type"], json!("object"));
            assert!(value["input_schema"]["properties"].is_object());
            assert_eq!(value["input_schema"]["additionalProperties"], json!(false));
        }

        #[test]
        fn fill_empty_schema_when_no_parameters() {
            assert_eq!(
                tool_to_anthropic(find_tool("portfolio_query"))["input_schema"],
                json!({
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false,
                }),
            );
        }
    }

    #[test]
    fn load_all_tools_on_construction() {
        let client = ClaudeClient::new(
            "key".into(),
            "claude-opus-4-7".into(),
            "system".into(),
            None,
            16_000,
        );

        assert_eq!(client.tools.len(), tools().len());
    }
}
