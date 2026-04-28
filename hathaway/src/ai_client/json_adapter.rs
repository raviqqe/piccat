//! A JSON AI client adapter.

use super::{AiClient, AiClientError, AiResponse, JsonAiClient, JsonToolOutput};
use crate::tool::{ToolCall, ToolError, ToolInput, ToolOutput};
use async_trait::async_trait;
use tokio::sync::Mutex;

/// A JSON AI client adapter.
pub struct JsonAiClientAdapter {
    client: Box<dyn JsonAiClient + Send + Sync>,
    errors: Mutex<Vec<JsonToolOutput>>,
}

impl JsonAiClientAdapter {
    /// Creates an adapter.
    pub fn new(client: Box<dyn JsonAiClient + Send + Sync>) -> Self {
        Self {
            client,
            errors: Default::default(),
        }
    }
}

#[async_trait]
impl AiClient for JsonAiClientAdapter {
    async fn send(
        &self,
        outputs: &[ToolCall<ToolOutput>],
    ) -> Result<AiResponse<ToolCall<ToolInput>>, AiClientError> {
        let mut errors = self.errors.lock().await;

        let response = self
            .client
            .send(
                &errors
                    .iter()
                    .cloned()
                    .chain(
                        outputs
                            .iter()
                            .map(|output| {
                                Ok(JsonToolOutput::new(
                                    output.id().into(),
                                    serialize_output(output.value())?,
                                ))
                            })
                            .collect::<Result<Vec<_>, serde_json::Error>>()?,
                    )
                    .collect::<Vec<_>>(),
            )
            .await?;

        let results = response
            .inputs()
            .iter()
            .map(|input| {
                (
                    input.id(),
                    deserialize_input(input.name(), input.arguments()),
                )
            })
            .partition::<Vec<_>, _>(|(_, result)| result.is_ok());

        *errors = results
            .1
            .into_iter()
            .map(|(id, result)| {
                Ok(JsonToolOutput::new(
                    id.into(),
                    serde_json::to_string(&Err::<(), _>(result.unwrap_err()))?,
                ))
            })
            .collect::<Result<Vec<_>, ToolError>>()?;

        Ok(AiResponse::new(
            response.text().into(),
            results
                .0
                .into_iter()
                .map(|(id, result)| ToolCall::new(id.into(), result.unwrap()))
                .collect(),
        ))
    }
}

fn serialize_output(value: &ToolOutput) -> Result<String, serde_json::Error> {
    match value {
        ToolOutput::QueryPortfolio(value) => serde_json::to_string(value),
        ToolOutput::QueryContract(value) => serde_json::to_string(value),
        ToolOutput::QueryMarketData(value) => serde_json::to_string(value),
        ToolOutput::QueryOrderResultList(value) => serde_json::to_string(value),
        ToolOutput::QueryOrderResult(value) => serde_json::to_string(value),
        ToolOutput::QueryTotalValues(value) => serde_json::to_string(value),
        ToolOutput::SubmitOrder(value) => serde_json::to_string(value),
        ToolOutput::Sleep(value) => serde_json::to_string(value),
        ToolOutput::SubscribeContract(value) => serde_json::to_string(value),
    }
}

fn deserialize_input(name: &str, arguments: &str) -> Result<ToolInput, ToolError> {
    match name {
        "query_portfolio" => Ok(ToolInput::QueryPortfolio),
        "query_contract" => Ok(ToolInput::QueryContract(serde_json::from_str(arguments)?)),
        "query_market_data" => Ok(ToolInput::QueryMarketData(serde_json::from_str(arguments)?)),
        "query_order_result_list" => Ok(ToolInput::QueryOrderResultList(serde_json::from_str(
            arguments,
        )?)),
        "query_order_result" => Ok(ToolInput::QueryOrderResult(serde_json::from_str(
            arguments,
        )?)),
        "query_total_values" => Ok(ToolInput::QueryTotalValues),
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
            ContractInput, MarketDataInput, OrderResultListInput, SleepInput,
            SubscribeContractInput, ToolCall, ToolError, ToolInput, ToolOutput,
        },
    };
    use alloc::sync::Arc;
    use core::time::Duration;

    struct FakeJsonAiClient {
        responses: Mutex<Vec<Result<AiResponse<JsonToolInput>, AiClientError>>>,
        outputs: Arc<Mutex<Vec<Vec<JsonToolOutput>>>>,
    }

    impl FakeJsonAiClient {
        fn new(
            responses: Vec<Result<AiResponse<JsonToolInput>, AiClientError>>,
            outputs: Arc<Mutex<Vec<Vec<JsonToolOutput>>>>,
        ) -> Self {
            Self {
                responses: Mutex::new(responses.into_iter().rev().collect()),
                outputs,
            }
        }
    }

    #[async_trait]
    impl JsonAiClient for FakeJsonAiClient {
        async fn send(
            &self,
            outputs: &[JsonToolOutput],
        ) -> Result<AiResponse<JsonToolInput>, AiClientError> {
            self.outputs.lock().await.push(outputs.to_vec());

            self.responses
                .lock()
                .await
                .pop()
                .unwrap_or(Err(AiClientError::new("no more responses")))
        }
    }

    fn json_response(inputs: Vec<JsonToolInput>) -> AiResponse<JsonToolInput> {
        AiResponse::new(String::new(), inputs)
    }

    fn create_adapter(
        responses: Vec<Result<AiResponse<JsonToolInput>, AiClientError>>,
    ) -> (JsonAiClientAdapter, Arc<Mutex<Vec<Vec<JsonToolOutput>>>>) {
        let outputs = Arc::new(Mutex::new(vec![]));

        (
            JsonAiClientAdapter::new(Box::new(FakeJsonAiClient::new(responses, outputs.clone()))),
            outputs,
        )
    }

    #[tokio::test]
    async fn convert_json_inputs_to_typed() {
        let response = create_adapter(vec![Ok(json_response(vec![
            JsonToolInput::new("id-1".into(), "query_portfolio".into(), "{}".into()),
            JsonToolInput::new(
                "id-2".into(),
                "sleep".into(),
                r#"{"duration":{"secs":60,"nanos":0}}"#.into(),
            ),
        ]))])
        .0
        .send(&[])
        .await
        .unwrap();

        assert_eq!(response.inputs().len(), 2);
        assert_eq!(*response.inputs()[0].value(), ToolInput::QueryPortfolio);
        assert_eq!(
            *response.inputs()[1].value(),
            ToolInput::Sleep(SleepInput {
                duration: Duration::from_secs(60)
            })
        );
    }

    #[tokio::test]
    async fn convert_typed_outputs_to_json() {
        assert!(
            create_adapter(vec![Ok(json_response(vec![]))])
                .0
                .send(&[ToolCall::new("id-1".into(), ToolOutput::Sleep(Ok(())))])
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn pass_through_text() {
        let response = create_adapter(vec![Ok(AiResponse::new(
            "hello world".into(),
            vec![JsonToolInput::new(
                "id-1".into(),
                "query_portfolio".into(),
                "{}".into(),
            )],
        ))])
        .0
        .send(&[])
        .await
        .unwrap();

        assert_eq!(response.text(), "hello world");
        assert_eq!(response.inputs().len(), 1);
    }

    #[tokio::test]
    async fn drop_unknown_tool_and_report_error_next_turn() {
        let (adapter, outputs) = create_adapter(vec![
            Ok(json_response(vec![JsonToolInput::new(
                "id-1".into(),
                "nonexistent".into(),
                "{}".into(),
            )])),
            Ok(json_response(vec![])),
        ]);

        let response = adapter.send(&[]).await.unwrap();

        assert!(response.inputs().is_empty());

        adapter.send(&[]).await.unwrap();

        let received = outputs.lock().await;

        assert_eq!(received.len(), 2);
        assert!(received[0].is_empty());
        assert_eq!(received[1].len(), 1);
        assert_eq!(received[1][0].id(), "id-1");
        assert_eq!(
            received[1][0].value(),
            r#"{"Err":{"UnknownTool":"nonexistent"}}"#
        );
    }

    #[tokio::test]
    async fn drop_invalid_arguments_and_report_error_next_turn() {
        let (adapter, outputs) = create_adapter(vec![
            Ok(json_response(vec![JsonToolInput::new(
                "id-1".into(),
                "query_market_data".into(),
                "invalid".into(),
            )])),
            Ok(json_response(vec![])),
        ]);

        let response = adapter.send(&[]).await.unwrap();

        assert!(response.inputs().is_empty());

        adapter.send(&[]).await.unwrap();

        let received = outputs.lock().await;

        assert_eq!(received.len(), 2);
        assert_eq!(received[1].len(), 1);
        assert_eq!(received[1][0].id(), "id-1");
        assert!(received[1][0].value().starts_with(r#"{"Err":{"Json":"#));
    }

    #[tokio::test]
    async fn return_valid_inputs_when_some_are_malformed() {
        let (adapter, outputs) = create_adapter(vec![
            Ok(json_response(vec![
                JsonToolInput::new("id-1".into(), "query_portfolio".into(), "{}".into()),
                JsonToolInput::new("id-2".into(), "nonexistent".into(), "{}".into()),
            ])),
            Ok(json_response(vec![])),
        ]);

        let response = adapter.send(&[]).await.unwrap();

        assert_eq!(response.inputs().len(), 1);
        assert_eq!(response.inputs()[0].id(), "id-1");

        adapter
            .send(&[ToolCall::new(
                "id-1".into(),
                ToolOutput::QueryPortfolio(Err(ToolError::Execution("failed".into()))),
            )])
            .await
            .unwrap();

        let received = outputs.lock().await;

        assert_eq!(received.len(), 2);
        assert_eq!(received[1].len(), 2);
        assert_eq!(received[1][0].id(), "id-2");
        assert_eq!(received[1][1].id(), "id-1");
    }

    #[tokio::test]
    async fn retain_error_across_send_failure() {
        let (adapter, outputs) = create_adapter(vec![
            Ok(json_response(vec![JsonToolInput::new(
                "id-1".into(),
                "nonexistent".into(),
                "{}".into(),
            )])),
            Err(AiClientError::new("transient")),
            Ok(json_response(vec![])),
        ]);

        adapter.send(&[]).await.unwrap();
        assert!(adapter.send(&[]).await.is_err());
        adapter.send(&[]).await.unwrap();

        let received = outputs.lock().await;

        assert_eq!(received.len(), 3);
        assert!(received[0].is_empty());
        assert_eq!(received[1].len(), 1);
        assert_eq!(received[1][0].id(), "id-1");
        assert_eq!(received[2].len(), 1);
        assert_eq!(received[2][0].id(), "id-1");
    }

    #[test]
    fn serialize_sleep_success() {
        assert_eq!(
            serialize_output(&ToolOutput::Sleep(Ok(()))).unwrap(),
            "{\"Ok\":null}"
        );
    }

    #[test]
    fn serialize_sleep_error() {
        assert_eq!(
            serialize_output(&ToolOutput::Sleep(Err(ToolError::Execution(
                "timeout".into(),
            ))))
            .unwrap(),
            "{\"Err\":{\"Execution\":\"timeout\"}}"
        );
    }

    #[test]
    fn deserialize_query_portfolio_input() {
        assert_eq!(
            deserialize_input("query_portfolio", "{}").unwrap(),
            ToolInput::QueryPortfolio
        );
    }

    #[test]
    fn deserialize_query_total_values_input() {
        assert_eq!(
            deserialize_input("query_total_values", "{}").unwrap(),
            ToolInput::QueryTotalValues,
        );
    }

    #[test]
    fn serialize_query_total_values_success() {
        assert_eq!(
            serialize_output(&ToolOutput::QueryTotalValues(Ok([(
                Currency::Usd,
                rust_decimal::Decimal::new(123, 0),
            )]
            .into())))
            .unwrap(),
            r#"{"Ok":{"USD":"123"}}"#,
        );
    }

    #[test]
    fn deserialize_query_market_data_input() {
        assert_eq!(
            deserialize_input("query_market_data", r#"{"contract_id": 42}"#).unwrap(),
            ToolInput::QueryMarketData(MarketDataInput {
                contract_id: ContractId::new(42)
            })
        );
    }

    #[test]
    fn deserialize_query_contract_input() {
        assert_eq!(
            deserialize_input("query_contract", r#"{"symbol": "AAPL", "currency": "USD"}"#,)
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
            deserialize_input("subscribe_contract", r#"{"contract_id": 7}"#).unwrap(),
            ToolInput::SubscribeContract(SubscribeContractInput {
                contract_id: ContractId::new(7),
            }),
        );
    }

    #[test]
    fn deserialize_sleep_input() {
        assert_eq!(
            deserialize_input("sleep", r#"{"duration": {"secs": 300, "nanos": 0}}"#).unwrap(),
            ToolInput::Sleep(SleepInput {
                duration: Duration::from_secs(300)
            })
        );
    }

    #[test]
    fn deserialize_query_order_result_list_input() {
        assert_eq!(
            deserialize_input(
                "query_order_result_list",
                r#"{"duration": {"secs": 3600, "nanos": 0}}"#,
            )
            .unwrap(),
            ToolInput::QueryOrderResultList(OrderResultListInput {
                duration: Duration::from_secs(3_600),
            }),
        );
    }

    #[test]
    fn fail_to_deserialize_unknown_tool() {
        assert!(deserialize_input("unknown", "{}").is_err());
    }

    #[test]
    fn fail_to_deserialize_invalid_arguments() {
        assert!(deserialize_input("query_market_data", "invalid").is_err());
    }
}
