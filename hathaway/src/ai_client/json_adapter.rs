//! A JSON AI client adapter.

use super::{AiClient, AiClientError, JsonAiClient, JsonToolOutput};
use crate::tool::{ToolCall, ToolError, ToolInput, ToolOutput};
use async_trait::async_trait;

/// A JSON AI client adapter.
pub struct JsonAiClientAdapter {
    client: Box<dyn JsonAiClient + Send + Sync>,
}

impl JsonAiClientAdapter {
    /// Creates an adapter.
    pub fn new(client: Box<dyn JsonAiClient + Send + Sync>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl AiClient for JsonAiClientAdapter {
    async fn send(
        &self,
        outputs: &[ToolCall<ToolOutput>],
    ) -> Result<Vec<ToolCall<ToolInput>>, AiClientError> {
        self.client
            .send(
                &outputs
                    .iter()
                    .map(|output| {
                        Ok(JsonToolOutput::new(
                            output.id().into(),
                            serialize_output_value(output.value())?,
                        ))
                    })
                    .collect::<Result<Vec<_>, serde_json::Error>>()?,
            )
            .await?
            .into_iter()
            .map(|input| {
                Ok(ToolCall::new(
                    input.id().into(),
                    deserialize_input_value(input.name(), input.arguments())?,
                ))
            })
            .collect()
    }
}

fn serialize_output_value(value: &ToolOutput) -> Result<String, serde_json::Error> {
    match value {
        ToolOutput::QueryPortfolio(value) => serde_json::to_string(value),
        ToolOutput::QueryContract(value) => serde_json::to_string(value),
        ToolOutput::QueryMarketData(value) => serde_json::to_string(value),
        ToolOutput::QueryOrderResult(value) => serde_json::to_string(value),
        ToolOutput::SubmitOrder(value) => serde_json::to_string(value),
        ToolOutput::Sleep(value) => serde_json::to_string(value),
        ToolOutput::SubscribeContract(value) => serde_json::to_string(value),
    }
}

fn deserialize_input_value(name: &str, arguments: &str) -> Result<ToolInput, ToolError> {
    match name {
        "query_portfolio" => Ok(ToolInput::QueryPortfolio),
        "query_contract" => Ok(ToolInput::QueryContract(serde_json::from_str(arguments)?)),
        "query_market_data" => Ok(ToolInput::QueryMarketData(serde_json::from_str(arguments)?)),
        "query_order_result" => Ok(ToolInput::QueryOrderResult(serde_json::from_str(
            arguments,
        )?)),
        "submit_order" => Ok(ToolInput::SubmitOrder(serde_json::from_str(arguments)?)),
        "sleep" => Ok(ToolInput::Sleep(serde_json::from_str(arguments)?)),
        "subscribe_contract" => Ok(ToolInput::SubscribeContract(serde_json::from_str(
            arguments,
        )?)),
        _ => Err(ToolError::UnknownTool(name.into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ContractId, Currency, JsonToolInput,
        tool::{
            ContractInput, MarketDataInput, SleepInput, SubscribeContractInput, ToolCall,
            ToolError, ToolInput, ToolOutput,
        },
    };
    use tokio::sync::Mutex;

    struct FakeJsonAiClient {
        responses: Mutex<Vec<Result<Vec<JsonToolInput>, AiClientError>>>,
    }

    impl FakeJsonAiClient {
        fn new(responses: Vec<Result<Vec<JsonToolInput>, AiClientError>>) -> Self {
            Self {
                responses: Mutex::new(responses.into_iter().rev().collect()),
            }
        }
    }

    #[async_trait]
    impl JsonAiClient for FakeJsonAiClient {
        async fn send(&self, _: &[JsonToolOutput]) -> Result<Vec<JsonToolInput>, AiClientError> {
            self.responses
                .lock()
                .await
                .pop()
                .unwrap_or(Err(AiClientError::new("no more responses")))
        }
    }

    fn create_adapter(
        responses: Vec<Result<Vec<JsonToolInput>, AiClientError>>,
    ) -> JsonAiClientAdapter {
        JsonAiClientAdapter::new(Box::new(FakeJsonAiClient::new(responses)))
    }

    #[tokio::test]
    async fn convert_json_inputs_to_typed() {
        let adapter = create_adapter(vec![Ok(vec![
            JsonToolInput::new("id-1".into(), "query_portfolio".into(), "{}".into()),
            JsonToolInput::new(
                "id-2".into(),
                "sleep".into(),
                r#"{"duration":{"secs":60,"nanos":0}}"#.into(),
            ),
        ])]);

        let inputs = adapter.send(&[]).await.unwrap();

        assert_eq!(inputs.len(), 2);
        assert_eq!(*inputs[0].value(), ToolInput::QueryPortfolio);
        assert_eq!(
            *inputs[1].value(),
            ToolInput::Sleep(SleepInput {
                duration: core::time::Duration::from_secs(60)
            })
        );
    }

    #[tokio::test]
    async fn convert_typed_outputs_to_json() {
        let adapter = create_adapter(vec![Ok(vec![])]);

        let outputs = [ToolCall::new("id-1".into(), ToolOutput::Sleep(Ok(())))];

        let result = adapter.send(&outputs).await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn fail_on_unknown_tool_name() {
        let adapter = create_adapter(vec![Ok(vec![JsonToolInput::new(
            "id-1".into(),
            "nonexistent".into(),
            "{}".into(),
        )])]);

        assert!(adapter.send(&[]).await.is_err());
    }

    #[tokio::test]
    async fn fail_on_invalid_arguments() {
        let adapter = create_adapter(vec![Ok(vec![JsonToolInput::new(
            "id-1".into(),
            "query_market_data".into(),
            "invalid".into(),
        )])]);

        assert!(adapter.send(&[]).await.is_err());
    }

    #[test]
    fn serialize_sleep_success() {
        assert_eq!(
            serialize_output_value(&ToolOutput::Sleep(Ok(()))).unwrap(),
            "{\"Ok\":null}"
        );
    }

    #[test]
    fn serialize_sleep_error() {
        assert_eq!(
            serialize_output_value(&ToolOutput::Sleep(Err(ToolError::Execution(
                "timeout".into(),
            ))))
            .unwrap(),
            "{\"Err\":{\"Execution\":\"timeout\"}}"
        );
    }

    #[test]
    fn deserialize_query_portfolio_input() {
        assert_eq!(
            deserialize_input_value("query_portfolio", "{}").unwrap(),
            ToolInput::QueryPortfolio
        );
    }

    #[test]
    fn deserialize_query_market_data_input() {
        assert_eq!(
            deserialize_input_value("query_market_data", r#"{"contract_id": 42}"#).unwrap(),
            ToolInput::QueryMarketData(MarketDataInput {
                contract_id: ContractId::new(42)
            })
        );
    }

    #[test]
    fn deserialize_query_contract_input() {
        assert_eq!(
            deserialize_input_value("query_contract", r#"{"symbol": "AAPL", "currency": "USD"}"#,)
                .unwrap(),
            ToolInput::QueryContract(ContractInput {
                symbol: "AAPL".into(),
                currency: Currency::Usd,
            }),
        );
    }

    #[test]
    fn deserialize_subscribe_contract_input() {
        assert_eq!(
            deserialize_input_value("subscribe_contract", r#"{"contract_id": 7}"#).unwrap(),
            ToolInput::SubscribeContract(SubscribeContractInput {
                contract_id: ContractId::new(7),
            }),
        );
    }

    #[test]
    fn deserialize_sleep_input() {
        assert_eq!(
            deserialize_input_value("sleep", r#"{"duration": {"secs": 300, "nanos": 0}}"#).unwrap(),
            ToolInput::Sleep(SleepInput {
                duration: core::time::Duration::from_secs(300)
            })
        );
    }

    #[test]
    fn fail_to_deserialize_unknown_tool() {
        assert!(deserialize_input_value("unknown", "{}").is_err());
    }

    #[test]
    fn fail_to_deserialize_invalid_arguments() {
        assert!(deserialize_input_value("query_market_data", "invalid").is_err());
    }
}
