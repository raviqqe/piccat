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
        text: &str,
        outputs: &[ToolCall<ToolOutput>],
    ) -> Result<AiResponse<ToolCall<ToolInput>>, AiClientError> {
        let mut errors = self.errors.lock().await;

        let response = self
            .client
            .send(
                text,
                &errors
                    .drain(..)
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
        ToolOutput::BarListQuery(value) => serde_json::to_string(value),
        ToolOutput::ChatMessageListQuery(value) => serde_json::to_string(value),
        ToolOutput::ChatMessageSendCommand(value) => serde_json::to_string(value),
        ToolOutput::ContractNewsArticleQuery(value) => serde_json::to_string(value),
        ToolOutput::ContractNewsSubscriptionCommand(value) => serde_json::to_string(value),
        ToolOutput::ContractNewsUnsubscriptionCommand(value) => serde_json::to_string(value),
        ToolOutput::ContractSearchQuery(value) => serde_json::to_string(value),
        ToolOutput::ContractResolutionQuery(value) => serde_json::to_string(value),
        ToolOutput::LatestBarQuery(value) => serde_json::to_string(value),
        ToolOutput::MarketDataHistoryQuery(value) => serde_json::to_string(value),
        ToolOutput::MarketDataQuery(value) => serde_json::to_string(value),
        ToolOutput::MarketDataSubscriptionCommand(value) => serde_json::to_string(value),
        ToolOutput::MarketDataSubscriptionListQuery(value) => serde_json::to_string(value),
        ToolOutput::MarketDataUnsubscriptionCommand(value) => serde_json::to_string(value),
        ToolOutput::MarketDepthQuery(value) => serde_json::to_string(value),
        ToolOutput::MarketDepthSubscriptionCommand(value) => serde_json::to_string(value),
        ToolOutput::MarketDepthSubscriptionListQuery(value) => serde_json::to_string(value),
        ToolOutput::MarketDepthUnsubscriptionCommand(value) => serde_json::to_string(value),
        ToolOutput::MemoryCreationCommand(value) => serde_json::to_string(value),
        ToolOutput::MemoryDeletionCommand(value) => serde_json::to_string(value),
        ToolOutput::MemoryKeyListQuery(value) => serde_json::to_string(value),
        ToolOutput::MemoryRecallQuery(value) => serde_json::to_string(value),
        ToolOutput::NewsArticleQuery(value) => serde_json::to_string(value),
        ToolOutput::OrderAnalysisQuery(value) => serde_json::to_string(value),
        ToolOutput::OrderCancellationCommand(value) => serde_json::to_string(value),
        ToolOutput::OrderResultListQuery(value) => serde_json::to_string(value),
        ToolOutput::OrderResultQuery(value) => serde_json::to_string(value),
        ToolOutput::OrderSubmissionCommand(value) => serde_json::to_string(value),
        ToolOutput::PortfolioQuery(value) => serde_json::to_string(value),
        ToolOutput::SleepCommand(value) => serde_json::to_string(value),
        ToolOutput::TotalValueQuery(value) => serde_json::to_string(value),
    }
}

fn deserialize_input(name: &str, arguments: &str) -> Result<ToolInput, ToolError> {
    match name {
        "bar_list_query" => Ok(ToolInput::BarListQuery(serde_json::from_str(arguments)?)),
        "chat_message_list_query" => Ok(ToolInput::ChatMessageListQuery(serde_json::from_str(
            arguments,
        )?)),
        "chat_message_send_command" => Ok(ToolInput::ChatMessageSendCommand(serde_json::from_str(
            arguments,
        )?)),
        "contract_news_article_query" => Ok(ToolInput::ContractNewsArticleQuery(
            serde_json::from_str(arguments)?,
        )),
        "contract_news_subscription_command" => Ok(ToolInput::ContractNewsSubscriptionCommand(
            serde_json::from_str(arguments)?,
        )),
        "contract_news_unsubscription_command" => Ok(ToolInput::ContractNewsUnsubscriptionCommand(
            serde_json::from_str(arguments)?,
        )),
        "contract_search_query" => Ok(ToolInput::ContractSearchQuery(serde_json::from_str(
            arguments,
        )?)),
        "contract_resolution_query" => Ok(ToolInput::ContractResolutionQuery(
            serde_json::from_str(arguments)?,
        )),
        "latest_bar_query" => Ok(ToolInput::LatestBarQuery(serde_json::from_str(arguments)?)),
        "market_data_history_query" => Ok(ToolInput::MarketDataHistoryQuery(serde_json::from_str(
            arguments,
        )?)),
        "market_data_query" => Ok(ToolInput::MarketDataQuery(serde_json::from_str(arguments)?)),
        "market_data_subscription_command" => Ok(ToolInput::MarketDataSubscriptionCommand(
            serde_json::from_str(arguments)?,
        )),
        "market_data_subscription_list_query" => Ok(ToolInput::MarketDataSubscriptionListQuery),
        "market_data_unsubscription_command" => Ok(ToolInput::MarketDataUnsubscriptionCommand(
            serde_json::from_str(arguments)?,
        )),
        "market_depth_query" => Ok(ToolInput::MarketDepthQuery(serde_json::from_str(
            arguments,
        )?)),
        "market_depth_subscription_command" => Ok(ToolInput::MarketDepthSubscriptionCommand(
            serde_json::from_str(arguments)?,
        )),
        "market_depth_subscription_list_query" => Ok(ToolInput::MarketDepthSubscriptionListQuery),
        "market_depth_unsubscription_command" => Ok(ToolInput::MarketDepthUnsubscriptionCommand(
            serde_json::from_str(arguments)?,
        )),
        "memory_creation_command" => Ok(ToolInput::MemoryCreationCommand(serde_json::from_str(
            arguments,
        )?)),
        "memory_deletion_command" => Ok(ToolInput::MemoryDeletionCommand(serde_json::from_str(
            arguments,
        )?)),
        "memory_key_list_query" => Ok(ToolInput::MemoryKeyListQuery),
        "memory_recall_query" => Ok(ToolInput::MemoryRecallQuery(serde_json::from_str(
            arguments,
        )?)),
        "news_article_query" => Ok(ToolInput::NewsArticleQuery(serde_json::from_str(
            arguments,
        )?)),
        "order_analysis_query" => Ok(ToolInput::OrderAnalysisQuery(serde_json::from_str(
            arguments,
        )?)),
        "order_cancellation_command" => Ok(ToolInput::OrderCancellationCommand(
            serde_json::from_str(arguments)?,
        )),
        "order_result_list_query" => Ok(ToolInput::OrderResultListQuery(serde_json::from_str(
            arguments,
        )?)),
        "order_result_query" => Ok(ToolInput::OrderResultQuery(serde_json::from_str(
            arguments,
        )?)),
        "order_submission_command" => Ok(ToolInput::OrderSubmissionCommand(serde_json::from_str(
            arguments,
        )?)),
        "portfolio_query" => Ok(ToolInput::PortfolioQuery),
        "sleep_command" => Ok(ToolInput::SleepCommand(serde_json::from_str(arguments)?)),
        "total_value_query" => Ok(ToolInput::TotalValueQuery),
        _ => Err(ToolError::UnknownTool(name.into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        JsonToolInput, MemoryKey,
        tool::{
            BarListInput, ContractResolutionInput, ContractSearchInput, LatestBarInput,
            MarketDataHistoryInput, MarketDataInput, MarketDataSubscriptionInput,
            MarketDataUnsubscriptionInput, MarketDepthSubscriptionInput,
            MarketDepthUnsubscriptionInput, OrderResultListInput, SleepInput, ToolCall, ToolError,
            ToolInput, ToolOutput,
        },
    };
    use alloc::sync::Arc;
    use core::time::Duration;
    use jiff::civil::date;
    use piccat_core::{
        Bar, BarInterval, Contract, ContractId, Currency, Money, OptionRight, Portfolio, Position,
        PriceIncrement, SecurityType, TickType,
    };
    use rust_decimal::Decimal;

    struct FakeJsonAiClient {
        responses: Mutex<Vec<Result<AiResponse<JsonToolInput>, AiClientError>>>,
        texts: Arc<Mutex<Vec<String>>>,
        outputs: Arc<Mutex<Vec<Vec<JsonToolOutput>>>>,
    }

    impl FakeJsonAiClient {
        fn new(
            responses: Vec<Result<AiResponse<JsonToolInput>, AiClientError>>,
            texts: Arc<Mutex<Vec<String>>>,
            outputs: Arc<Mutex<Vec<Vec<JsonToolOutput>>>>,
        ) -> Self {
            Self {
                responses: Mutex::new(responses.into_iter().rev().collect()),
                texts,
                outputs,
            }
        }
    }

    #[async_trait]
    impl JsonAiClient for FakeJsonAiClient {
        async fn send(
            &self,
            text: &str,
            outputs: &[JsonToolOutput],
        ) -> Result<AiResponse<JsonToolInput>, AiClientError> {
            self.texts.lock().await.push(text.into());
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

    type RecordedTexts = Arc<Mutex<Vec<String>>>;
    type RecordedOutputs = Arc<Mutex<Vec<Vec<JsonToolOutput>>>>;

    fn create_adapter(
        responses: Vec<Result<AiResponse<JsonToolInput>, AiClientError>>,
    ) -> (JsonAiClientAdapter, RecordedTexts, RecordedOutputs) {
        let texts = Arc::new(Mutex::new(vec![]));
        let outputs = Arc::new(Mutex::new(vec![]));

        (
            JsonAiClientAdapter::new(Box::new(FakeJsonAiClient::new(
                responses,
                texts.clone(),
                outputs.clone(),
            ))),
            texts,
            outputs,
        )
    }

    #[tokio::test]
    async fn convert_json_inputs_to_typed() {
        let response = create_adapter(vec![Ok(json_response(vec![
            JsonToolInput::new("id-1".into(), "portfolio_query".into(), "{}".into()),
            JsonToolInput::new(
                "id-2".into(),
                "sleep_command".into(),
                r#"{"duration":{"secs":60,"nanos":0}}"#.into(),
            ),
        ]))])
        .0
        .send("", &[])
        .await
        .unwrap();

        assert_eq!(response.inputs().len(), 2);
        assert_eq!(*response.inputs()[0].value(), ToolInput::PortfolioQuery);
        assert_eq!(
            *response.inputs()[1].value(),
            ToolInput::SleepCommand(SleepInput {
                duration: Duration::from_secs(60)
            })
        );
    }

    #[tokio::test]
    async fn convert_typed_outputs_to_json() {
        assert!(
            create_adapter(vec![Ok(json_response(vec![]))])
                .0
                .send(
                    "",
                    &[ToolCall::new(
                        "id-1".into(),
                        ToolOutput::SleepCommand(Ok(()))
                    )]
                )
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn forward_text_to_underlying_client() {
        let (adapter, texts, _) = create_adapter(vec![Ok(json_response(vec![]))]);

        adapter.send("hello sub-agent", &[]).await.unwrap();

        assert_eq!(texts.lock().await.as_slice(), &["hello sub-agent"]);
    }

    #[tokio::test]
    async fn pass_through_text() {
        let response = create_adapter(vec![Ok(AiResponse::new(
            "hello world".into(),
            vec![JsonToolInput::new(
                "id-1".into(),
                "portfolio_query".into(),
                "{}".into(),
            )],
        ))])
        .0
        .send("", &[])
        .await
        .unwrap();

        assert_eq!(response.text(), "hello world");
        assert_eq!(response.inputs().len(), 1);
    }

    #[tokio::test]
    async fn drop_unknown_tool_and_report_error_next_turn() {
        let (adapter, _, outputs) = create_adapter(vec![
            Ok(json_response(vec![JsonToolInput::new(
                "id-1".into(),
                "nonexistent".into(),
                "{}".into(),
            )])),
            Ok(json_response(vec![])),
        ]);

        let response = adapter.send("", &[]).await.unwrap();

        assert!(response.inputs().is_empty());

        adapter.send("", &[]).await.unwrap();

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
        let (adapter, _, outputs) = create_adapter(vec![
            Ok(json_response(vec![JsonToolInput::new(
                "id-1".into(),
                "market_data_query".into(),
                "invalid".into(),
            )])),
            Ok(json_response(vec![])),
        ]);

        let response = adapter.send("", &[]).await.unwrap();

        assert!(response.inputs().is_empty());

        adapter.send("", &[]).await.unwrap();

        let received = outputs.lock().await;

        assert_eq!(received.len(), 2);
        assert_eq!(received[1].len(), 1);
        assert_eq!(received[1][0].id(), "id-1");
        assert!(received[1][0].value().starts_with(r#"{"Err":{"Json":"#));
    }

    #[tokio::test]
    async fn return_valid_inputs_when_some_are_malformed() {
        let (adapter, _, outputs) = create_adapter(vec![
            Ok(json_response(vec![
                JsonToolInput::new("id-1".into(), "portfolio_query".into(), "{}".into()),
                JsonToolInput::new("id-2".into(), "nonexistent".into(), "{}".into()),
            ])),
            Ok(json_response(vec![])),
        ]);

        let response = adapter.send("", &[]).await.unwrap();

        assert_eq!(response.inputs().len(), 1);
        assert_eq!(response.inputs()[0].id(), "id-1");

        adapter
            .send(
                "",
                &[ToolCall::new(
                    "id-1".into(),
                    ToolOutput::PortfolioQuery(Err(ToolError::Execution("failed".into()))),
                )],
            )
            .await
            .unwrap();

        let received = outputs.lock().await;

        assert_eq!(received.len(), 2);
        assert_eq!(received[1].len(), 2);
        assert_eq!(received[1][0].id(), "id-2");
        assert_eq!(received[1][1].id(), "id-1");
    }

    #[tokio::test]
    async fn drop_error_on_send_failure() {
        let (adapter, _, outputs) = create_adapter(vec![
            Ok(json_response(vec![JsonToolInput::new(
                "id-1".into(),
                "nonexistent".into(),
                "{}".into(),
            )])),
            Err(AiClientError::new("transient")),
            Ok(json_response(vec![])),
        ]);

        adapter.send("", &[]).await.unwrap();
        assert!(adapter.send("", &[]).await.is_err());
        adapter.send("", &[]).await.unwrap();

        let received = outputs.lock().await;

        assert_eq!(received.len(), 3);
        assert!(received[0].is_empty());
        assert_eq!(received[1].len(), 1);
        assert_eq!(received[1][0].id(), "id-1");
        assert!(received[2].is_empty());
    }

    #[test]
    fn serialize_sleep_command_success() {
        assert_eq!(
            serialize_output(&ToolOutput::SleepCommand(Ok(()))).unwrap(),
            "{\"Ok\":null}"
        );
    }

    #[test]
    fn serialize_sleep_command_error() {
        assert_eq!(
            serialize_output(&ToolOutput::SleepCommand(Err(ToolError::Execution(
                "timeout".into(),
            ))))
            .unwrap(),
            "{\"Err\":{\"Execution\":\"timeout\"}}"
        );
    }

    #[test]
    fn deserialize_portfolio_query_input() {
        assert_eq!(
            deserialize_input("portfolio_query", "{}").unwrap(),
            ToolInput::PortfolioQuery
        );
    }

    #[test]
    fn serialize_portfolio_query_success() {
        assert_eq!(
            serialize_output(&ToolOutput::PortfolioQuery(Ok(Box::new(
                Portfolio::new(
                    [(Currency::Usd, Decimal::new(100, 0))].into(),
                    [(
                        ContractId::new(1),
                        Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                    )]
                    .into(),
                    Money::new(Decimal::new(320, 0), Currency::Usd),
                )
                .with_settled_cash(Some(Money::new(Decimal::new(80, 0), Currency::Usd))),
            ))))
            .unwrap(),
            r#"{"Ok":{"cash":{"USD":"100"},"positions":{"1":{"quantity":"10","average_cost":"150.00"}},"settled_cash":{"amount":"80","currency":"USD"},"buying_power":{"amount":"320","currency":"USD"}}}"#,
        );
    }

    #[test]
    fn deserialize_total_value_query_input() {
        assert_eq!(
            deserialize_input("total_value_query", "{}").unwrap(),
            ToolInput::TotalValueQuery,
        );
    }

    #[test]
    fn deserialize_market_data_subscription_list_query_input() {
        assert_eq!(
            deserialize_input("market_data_subscription_list_query", "{}").unwrap(),
            ToolInput::MarketDataSubscriptionListQuery,
        );
    }

    #[test]
    fn deserialize_market_depth_subscription_list_query_input() {
        assert_eq!(
            deserialize_input("market_depth_subscription_list_query", "{}").unwrap(),
            ToolInput::MarketDepthSubscriptionListQuery,
        );
    }

    #[test]
    fn serialize_total_value_query_success() {
        assert_eq!(
            serialize_output(&ToolOutput::TotalValueQuery(Ok([(
                Currency::Usd,
                Decimal::new(123, 0),
            )]
            .into())))
            .unwrap(),
            r#"{"Ok":{"USD":"123"}}"#,
        );
    }

    #[test]
    fn deserialize_market_data_query_input() {
        assert_eq!(
            deserialize_input("market_data_query", r#"{"contract_id": 42}"#).unwrap(),
            ToolInput::MarketDataQuery(MarketDataInput {
                contract_id: ContractId::new(42)
            })
        );
    }

    #[test]
    fn deserialize_market_data_history_query_input() {
        assert_eq!(
            deserialize_input(
                "market_data_history_query",
                r#"{
                    "contract_id": 42,
                    "duration": {"secs": 3600, "nanos": 0},
                    "price_tick_types": ["last"],
                    "size_tick_types": ["volume"]
                }"#,
            )
            .unwrap(),
            ToolInput::MarketDataHistoryQuery(MarketDataHistoryInput {
                contract_id: ContractId::new(42),
                duration: Duration::from_secs(3_600),
                price_tick_types: [TickType::Last].into(),
                size_tick_types: [TickType::Volume].into(),
            }),
        );
    }

    #[test]
    fn deserialize_latest_bar_query_input() {
        assert_eq!(
            deserialize_input(
                "latest_bar_query",
                r#"{"contract_id": 42, "interval": "five_minute"}"#,
            )
            .unwrap(),
            ToolInput::LatestBarQuery(LatestBarInput {
                contract_id: ContractId::new(42),
                interval: BarInterval::FiveMinute,
            }),
        );
    }

    #[test]
    fn deserialize_bar_list_query_input() {
        assert_eq!(
            deserialize_input(
                "bar_list_query",
                r#"{
                    "contract_id": 42,
                    "interval": "day",
                    "duration": {"secs": 3600, "nanos": 0}
                }"#,
            )
            .unwrap(),
            ToolInput::BarListQuery(BarListInput {
                contract_id: ContractId::new(42),
                interval: BarInterval::Day,
                duration: Duration::from_secs(3_600),
            }),
        );
    }

    #[test]
    fn serialize_latest_bar_query_success() {
        assert_eq!(
            serialize_output(&ToolOutput::LatestBarQuery(Ok(Some(Box::new(Bar::new(
                Duration::from_mins(1),
                "2026-05-21T14:37:00Z".parse().unwrap(),
                Decimal::new(15000, 2),
                Decimal::new(15200, 2),
                Decimal::new(14900, 2),
                Decimal::new(15100, 2),
                1_000,
                10,
                Decimal::new(15050, 2),
            ))))))
            .unwrap(),
            r#"{"Ok":{"interval":{"secs":60,"nanos":0},"opened_at":"2026-05-21T14:37:00Z","open":"150.00","high":"152.00","low":"149.00","close":"151.00","volume":1000,"trade_count":10,"vwap":"150.50"}}"#,
        );
    }

    #[test]
    fn serialize_latest_bar_query_without_bar() {
        assert_eq!(
            serialize_output(&ToolOutput::LatestBarQuery(Ok(None))).unwrap(),
            r#"{"Ok":null}"#,
        );
    }

    #[test]
    fn deserialize_contract_search_query_input() {
        assert_eq!(
            deserialize_input(
                "contract_search_query",
                r#"{"symbol": "AAPL", "currency": "USD"}"#,
            )
            .unwrap(),
            ToolInput::ContractSearchQuery(ContractSearchInput {
                symbol: "AAPL".into(),
                currency: Currency::Usd,
            }),
        );
    }

    #[test]
    fn deserialize_contract_resolution_query_input() {
        assert_eq!(
            deserialize_input("contract_resolution_query", r#"{"contract_id": 42}"#).unwrap(),
            ToolInput::ContractResolutionQuery(ContractResolutionInput {
                contract_id: ContractId::new(42),
            }),
        );
    }

    #[test]
    fn serialize_contract_search_query_success() {
        assert_eq!(
            serialize_output(&ToolOutput::ContractSearchQuery(Ok(vec![Contract::new(
                ContractId::new(1),
                "7203".into(),
                Currency::Jpy,
                "TSEJ".into(),
                SecurityType::Stock,
                vec![
                    PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 1)),
                    PriceIncrement::new(Decimal::new(10_000, 0), Decimal::new(5, 1)),
                ],
                Some(Decimal::new(100, 0)),
            )])))
            .unwrap(),
            r#"{"Ok":[{"id":1,"symbol":"7203","currency":"JPY","exchange":"TSEJ","security_type":"stock","price_increments":[{"lower_bound":"0","increment":"0.1"},{"lower_bound":"10000","increment":"0.5"}],"lot_size":"100"}]}"#,
        );
    }

    #[test]
    fn serialize_contract_resolution_query_success() {
        assert_eq!(
            serialize_output(&ToolOutput::ContractResolutionQuery(Ok(Box::new(
                Contract::new(
                    ContractId::new(2),
                    "SPY".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                    vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 2))],
                    None,
                ),
            ))))
            .unwrap(),
            r#"{"Ok":{"id":2,"symbol":"SPY","currency":"USD","exchange":"SMART","security_type":"stock","price_increments":[{"lower_bound":"0","increment":"0.01"}]}}"#,
        );
    }

    #[test]
    fn serialize_contract_resolution_query_success_with_future() {
        assert_eq!(
            serialize_output(&ToolOutput::ContractResolutionQuery(Ok(Box::new(
                Contract::new(
                    ContractId::new(3),
                    "ES".into(),
                    Currency::Usd,
                    "CME".into(),
                    SecurityType::Future {
                        last_trading_day: date(2026, 12, 18),
                        multiplier: Decimal::new(50, 0),
                        trading_class: "ES".into(),
                    },
                    vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(25, 2))],
                    None,
                ),
            ))))
            .unwrap(),
            r#"{"Ok":{"id":3,"symbol":"ES","currency":"USD","exchange":"CME","security_type":"future","last_trading_day":"2026-12-18","multiplier":"50","trading_class":"ES","price_increments":[{"lower_bound":"0","increment":"0.25"}]}}"#,
        );
    }

    #[test]
    fn serialize_contract_resolution_query_success_with_option() {
        assert_eq!(
            serialize_output(&ToolOutput::ContractResolutionQuery(Ok(Box::new(
                Contract::new(
                    ContractId::new(4),
                    "SPX".into(),
                    Currency::Usd,
                    "CBOE".into(),
                    SecurityType::Option {
                        last_trading_day: date(2026, 12, 17),
                        strike: Decimal::new(6000, 0),
                        right: OptionRight::Call,
                        multiplier: Decimal::new(100, 0),
                        trading_class: "SPX".into(),
                    },
                    vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(5, 2))],
                    None,
                ),
            ))))
            .unwrap(),
            r#"{"Ok":{"id":4,"symbol":"SPX","currency":"USD","exchange":"CBOE","security_type":"option","last_trading_day":"2026-12-17","strike":"6000","right":"call","multiplier":"100","trading_class":"SPX","price_increments":[{"lower_bound":"0","increment":"0.05"}]}}"#,
        );
    }

    #[test]
    fn deserialize_market_data_subscription_command_input() {
        assert_eq!(
            deserialize_input("market_data_subscription_command", r#"{"contract_id": 7}"#).unwrap(),
            ToolInput::MarketDataSubscriptionCommand(MarketDataSubscriptionInput {
                contract_id: ContractId::new(7),
            }),
        );
    }

    #[test]
    fn deserialize_market_data_unsubscription_command_input() {
        assert_eq!(
            deserialize_input(
                "market_data_unsubscription_command",
                r#"{"contract_id": 7}"#
            )
            .unwrap(),
            ToolInput::MarketDataUnsubscriptionCommand(MarketDataUnsubscriptionInput {
                contract_id: ContractId::new(7),
            }),
        );
    }

    #[test]
    fn deserialize_contract_news_subscription_command_input() {
        use crate::tool::ContractNewsSubscriptionInput;

        assert_eq!(
            deserialize_input(
                "contract_news_subscription_command",
                r#"{"contract_id": 9}"#,
            )
            .unwrap(),
            ToolInput::ContractNewsSubscriptionCommand(ContractNewsSubscriptionInput {
                contract_id: ContractId::new(9),
            }),
        );
    }

    #[test]
    fn deserialize_contract_news_unsubscription_command_input() {
        use crate::tool::ContractNewsUnsubscriptionInput;

        assert_eq!(
            deserialize_input(
                "contract_news_unsubscription_command",
                r#"{"contract_id": 9}"#,
            )
            .unwrap(),
            ToolInput::ContractNewsUnsubscriptionCommand(ContractNewsUnsubscriptionInput {
                contract_id: ContractId::new(9),
            }),
        );
    }

    #[test]
    fn deserialize_contract_news_article_query_input() {
        use crate::tool::ContractNewsArticleInput;

        assert_eq!(
            deserialize_input(
                "contract_news_article_query",
                r#"{"contract_id": 9, "duration": {"secs": 3600, "nanos": 0}}"#,
            )
            .unwrap(),
            ToolInput::ContractNewsArticleQuery(ContractNewsArticleInput {
                contract_id: ContractId::new(9),
                duration: Duration::from_secs(3_600),
            }),
        );
    }

    #[test]
    fn deserialize_news_article_query_input() {
        use crate::tool::NewsArticleInput;

        assert_eq!(
            deserialize_input(
                "news_article_query",
                r#"{"duration": {"secs": 3600, "nanos": 0}}"#,
            )
            .unwrap(),
            ToolInput::NewsArticleQuery(NewsArticleInput {
                duration: Duration::from_secs(3_600),
            }),
        );
    }

    #[test]
    fn deserialize_market_depth_subscription_command_input() {
        assert_eq!(
            deserialize_input("market_depth_subscription_command", r#"{"contract_id": 9}"#,)
                .unwrap(),
            ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                contract_id: ContractId::new(9),
            }),
        );
    }

    #[test]
    fn deserialize_market_depth_unsubscription_command_input() {
        assert_eq!(
            deserialize_input(
                "market_depth_unsubscription_command",
                r#"{"contract_id": 9}"#,
            )
            .unwrap(),
            ToolInput::MarketDepthUnsubscriptionCommand(MarketDepthUnsubscriptionInput {
                contract_id: ContractId::new(9),
            }),
        );
    }

    #[test]
    fn deserialize_sleep_command_input() {
        assert_eq!(
            deserialize_input(
                "sleep_command",
                r#"{"duration": {"secs": 300, "nanos": 0}}"#
            )
            .unwrap(),
            ToolInput::SleepCommand(SleepInput {
                duration: Duration::from_secs(300)
            })
        );
    }

    #[test]
    fn deserialize_order_result_list_query_input() {
        assert_eq!(
            deserialize_input(
                "order_result_list_query",
                r#"{"duration": {"secs": 3600, "nanos": 0}}"#,
            )
            .unwrap(),
            ToolInput::OrderResultListQuery(OrderResultListInput {
                duration: Duration::from_secs(3_600),
            }),
        );
    }

    #[test]
    fn deserialize_memory_recall_query_input() {
        use crate::tool::MemoryRecallInput;

        assert_eq!(
            deserialize_input("memory_recall_query", r#"{"key": "earnings_run"}"#).unwrap(),
            ToolInput::MemoryRecallQuery(MemoryRecallInput {
                key: "earnings_run".into(),
            }),
        );
    }

    #[test]
    fn deserialize_memory_creation_command_input() {
        use crate::tool::MemoryCreationInput;

        assert_eq!(
            deserialize_input(
                "memory_creation_command",
                r#"{"key": "earnings_run", "value": "fade by day three"}"#,
            )
            .unwrap(),
            ToolInput::MemoryCreationCommand(MemoryCreationInput {
                key: "earnings_run".into(),
                value: "fade by day three".into(),
            }),
        );
    }

    #[test]
    fn deserialize_memory_deletion_command_input() {
        use crate::tool::MemoryDeletionInput;

        assert_eq!(
            deserialize_input("memory_deletion_command", r#"{"key": "earnings_run"}"#).unwrap(),
            ToolInput::MemoryDeletionCommand(MemoryDeletionInput {
                key: "earnings_run".into(),
            }),
        );
    }

    #[test]
    fn deserialize_memory_key_list_query_input() {
        assert_eq!(
            deserialize_input("memory_key_list_query", "{}").unwrap(),
            ToolInput::MemoryKeyListQuery,
        );
    }

    #[test]
    fn serialize_memory_creation_command_success() {
        assert_eq!(
            serialize_output(&ToolOutput::MemoryCreationCommand(Ok(()))).unwrap(),
            "{\"Ok\":null}",
        );
    }

    #[test]
    fn serialize_memory_creation_command_error() {
        assert_eq!(
            serialize_output(&ToolOutput::MemoryCreationCommand(Err(
                ToolError::Execution("creation failed".into(),)
            )))
            .unwrap(),
            r#"{"Err":{"Execution":"creation failed"}}"#,
        );
    }

    #[test]
    fn serialize_memory_key_list_query_success() {
        assert_eq!(
            serialize_output(&ToolOutput::MemoryKeyListQuery(Ok(vec![MemoryKey::new(
                "earnings_run".into(),
                "2025-01-15T16:00:00Z".parse().unwrap(),
            )])))
            .unwrap(),
            r#"{"Ok":[{"key":"earnings_run","created_at":"2025-01-15T16:00:00Z"}]}"#,
        );
    }

    #[test]
    fn deserialize_chat_message_list_query_input() {
        use crate::tool::ChatMessageListInput;

        assert_eq!(
            deserialize_input(
                "chat_message_list_query",
                r#"{"group_id": "00000000-0000-0000-0000-000000000001", "limit": 10}"#,
            )
            .unwrap(),
            ToolInput::ChatMessageListQuery(ChatMessageListInput {
                group_id: uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap(),
                limit: 10,
            }),
        );
    }

    #[test]
    fn deserialize_chat_message_send_command_input() {
        use crate::tool::ChatMessageSendInput;

        assert_eq!(
            deserialize_input(
                "chat_message_send_command",
                r#"{
                    "group_id": "00000000-0000-0000-0000-000000000001",
                    "content": "hello"
                }"#,
            )
            .unwrap(),
            ToolInput::ChatMessageSendCommand(ChatMessageSendInput {
                group_id: uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap(),
                content: "hello".into(),
            }),
        );
    }

    #[test]
    fn serialize_chat_message_list_query_success() {
        assert_eq!(
            serialize_output(&ToolOutput::ChatMessageListQuery(Ok(vec![
                crate::ChatMessage::new(
                    uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap(),
                    "trader_a".into(),
                    "hello".into(),
                    "2025-01-15T16:00:00Z".parse().unwrap(),
                ),
            ])))
            .unwrap(),
            r#"{"Ok":[{"group_id":"00000000-0000-0000-0000-000000000001","sender":"trader_a","content":"hello","created_at":"2025-01-15T16:00:00Z"}]}"#,
        );
    }

    #[test]
    fn serialize_chat_message_list_query_error() {
        assert_eq!(
            serialize_output(&ToolOutput::ChatMessageListQuery(Err(
                ToolError::Execution("failed".into(),)
            )))
            .unwrap(),
            r#"{"Err":{"Execution":"failed"}}"#,
        );
    }

    #[test]
    fn serialize_chat_message_send_command_success() {
        assert_eq!(
            serialize_output(&ToolOutput::ChatMessageSendCommand(Ok(Box::new(
                crate::ChatMessage::new(
                    uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap(),
                    "trader_a".into(),
                    "hello".into(),
                    "2025-01-15T16:00:00Z".parse().unwrap(),
                ),
            ))))
            .unwrap(),
            r#"{"Ok":{"group_id":"00000000-0000-0000-0000-000000000001","sender":"trader_a","content":"hello","created_at":"2025-01-15T16:00:00Z"}}"#,
        );
    }

    #[test]
    fn serialize_chat_message_send_command_error() {
        assert_eq!(
            serialize_output(&ToolOutput::ChatMessageSendCommand(Err(
                ToolError::Execution("failed".into(),)
            )))
            .unwrap(),
            r#"{"Err":{"Execution":"failed"}}"#,
        );
    }

    #[test]
    fn fail_to_deserialize_unknown_tool() {
        assert!(deserialize_input("unknown", "{}").is_err());
    }

    #[test]
    fn fail_to_deserialize_invalid_arguments() {
        assert!(deserialize_input("market_data_query", "invalid").is_err());
    }
}
