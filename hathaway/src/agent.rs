//! An agent.

mod profile;
mod role;

pub use self::{profile::AgentProfile, role::AgentRole};
use crate::{Error, ai_client::AiClient, tool_executor::ToolExecutor};
use alloc::sync::Arc;
use futures::future::join_all;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Meter},
};
use tracing::info;

/// An agent.
pub struct Agent {
    executor: Arc<ToolExecutor>,
    ai_client: Box<dyn AiClient + Send + Sync>,
    name: String,
    role: String,
    cycles: Counter<u64>,
    attributes: [KeyValue; 2],
}

impl Agent {
    /// Creates an agent.
    pub fn new(
        executor: Arc<ToolExecutor>,
        ai_client: Box<dyn AiClient + Send + Sync>,
        name: String,
        role: String,
        meter: &Meter,
    ) -> Self {
        let attributes = [
            KeyValue::new("agent", name.clone()),
            KeyValue::new("role", role.clone()),
        ];

        Self {
            executor,
            ai_client,
            name,
            role,
            cycles: meter.u64_counter("cycles").build(),
            attributes,
        }
    }

    /// Runs a loop.
    pub async fn run(&self) -> Result<(), Error> {
        info!(agent = %self.name, role = %self.role, "starting agentic loop");

        let mut outputs = vec![];

        loop {
            let response = self.ai_client.send("", &outputs).await?;

            info!(agent = %self.name, role = %self.role, text = response.text(), "received text");
            info!(
                agent = %self.name,
                role = %self.role,
                inputs = response.inputs().len(),
                "received tool inputs",
            );

            outputs = join_all(
                response
                    .inputs()
                    .iter()
                    .map(|input| self.executor.execute(input)),
            )
            .await;

            self.cycles.add(1, &self.attributes);
            info!(agent = %self.name, role = %self.role, "cycle finished");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TotalValueCalculator, TursoChatStore, TursoMemoryStore,
        ai_client::{AiClientError, AiResponse, StubAiClient},
        store::turso::create_test_database,
        tool::{
            MarketDataInput, OrderSubmissionInput, SleepInput, ToolCall, ToolInput, ToolOutput,
            tools,
        },
        tool_executor::ToolExecutorConfig,
    };
    use alloc::collections::{BTreeMap, BTreeSet};
    use chrono::Utc;
    use gigi::{BrokerClient, StubBrokerClient};
    use mafty::{
        Contract, ContractId, Currency, MarketData, Order, OrderSide, OrderType, OrderValue,
        Portfolio, Position, StubTimer, TimeInForce,
    };
    use rust_decimal::Decimal;
    use tokio::{task::yield_now, time::Duration};
    use uuid::Uuid;

    const AAPL_ID: ContractId = ContractId::new(1);
    const MSFT_ID: ContractId = ContractId::new(2);

    fn aapl_contract() -> Contract {
        Contract::restore(AAPL_ID, "AAPL".into(), Currency::Usd, "SMART".into())
    }

    fn msft_contract() -> Contract {
        Contract::restore(MSFT_ID, "MSFT".into(), Currency::Usd, "SMART".into())
    }

    fn aapl_market_data(close: Decimal) -> MarketData {
        MarketData::new(AAPL_ID, Utc::now()).with_close(Some(close))
    }

    fn msft_market_data(close: Decimal) -> MarketData {
        MarketData::new(MSFT_ID, Utc::now()).with_close(Some(close))
    }

    fn usd_cash(amount: Decimal) -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, amount)].into()
    }

    fn sample_positions() -> BTreeMap<ContractId, Position> {
        [(
            AAPL_ID,
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn default_stub() -> StubBrokerClient {
        StubBrokerClient::new()
            .with_contracts(vec![aapl_contract()])
            .with_subscribed_contracts([AAPL_ID].into())
            .with_portfolio(Portfolio::new(
                usd_cash(Decimal::new(100_000_00, 2)),
                sample_positions(),
            ))
            .with_market_data(AAPL_ID, aapl_market_data(Decimal::new(15100, 2)))
    }

    fn canned_order(side: OrderSide, order_type: OrderType, quantity: Decimal) -> Order {
        Order::restore(
            Uuid::nil(),
            AAPL_ID,
            side,
            order_type,
            quantity,
            TimeInForce::FillOrKill,
            false,
            Utc::now(),
        )
    }

    fn all_tool_names() -> BTreeSet<String> {
        tools().iter().map(|tool| tool.name().to_owned()).collect()
    }

    fn test_executor_config(
        currencies: BTreeSet<Currency>,
        max_position_ratio: Decimal,
        min_cash_reserve_ratio: Decimal,
    ) -> ToolExecutorConfig {
        ToolExecutorConfig::new(
            currencies,
            50,
            max_position_ratio,
            min_cash_reserve_ratio,
            "test_agent".into(),
            BTreeSet::new(),
            all_tool_names(),
        )
    }

    fn default_executor_config() -> ToolExecutorConfig {
        test_executor_config(
            [Currency::Usd].into(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
        )
    }

    fn tool_input(value: ToolInput) -> ToolCall<ToolInput> {
        ToolCall::new(format!("call-{}", value.name()), value)
    }

    fn submit_order_value(side: OrderSide, order_type: OrderType, quantity: Decimal) -> ToolInput {
        ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
            order: OrderValue::new(AAPL_ID, side, order_type, quantity, TimeInForce::FillOrKill),
            rationale: "Strong cloud revenue growth and expanding enterprise adoption drive upside potential".into(),
        })
    }

    fn sleep_input(seconds: u64) -> ToolCall<ToolInput> {
        tool_input(ToolInput::SleepCommand(SleepInput {
            duration: Duration::from_secs(seconds),
        }))
    }

    fn ai_response(inputs: Vec<ToolCall<ToolInput>>) -> AiResponse<ToolCall<ToolInput>> {
        AiResponse::new(String::new(), inputs)
    }

    async fn create_executor(
        stub: StubBrokerClient,
        executor_config: ToolExecutorConfig,
    ) -> Arc<ToolExecutor> {
        let database = create_test_database().await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database, timer.clone()));
        let meter = opentelemetry::global::meter("hathaway");
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(stub);

        Arc::new(ToolExecutor::new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            memory_store,
            chat_store,
            executor_config,
            &meter,
        ))
    }

    async fn create_agent(
        responses: Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>,
        stub: StubBrokerClient,
        executor_config: ToolExecutorConfig,
    ) -> Agent {
        Agent::new(
            create_executor(stub, executor_config).await,
            Box::new(StubAiClient::new(responses)),
            "test_agent".into(),
            "test_role".into(),
            &opentelemetry::global::meter("hathaway"),
        )
    }

    #[tokio::test]
    async fn run_hold_cycle() {
        let agent = create_agent(
            vec![
                Ok(ai_response(vec![tool_input(ToolInput::PortfolioQuery)])),
                Ok(ai_response(vec![sleep_input(300)])),
            ],
            default_stub(),
            default_executor_config(),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;

        assert!(matches!(
            outputs[0].value(),
            ToolOutput::PortfolioQuery(Ok(_))
        ));

        let response = agent.ai_client.send("", &outputs).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;

        assert_eq!(*outputs[0].value(), ToolOutput::SleepCommand(Ok(())));
    }

    #[tokio::test]
    async fn submit_buy_order() {
        let order_type = OrderType::Limit {
            price: Decimal::new(40000, 2),
        };
        let agent = create_agent(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                OrderSide::Buy,
                order_type,
                Decimal::new(5, 0),
            ))]))],
            default_stub().with_submitted_order(canned_order(
                OrderSide::Buy,
                order_type,
                Decimal::new(5, 0),
            )),
            default_executor_config(),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;

        yield_now().await;

        let ToolOutput::OrderSubmissionCommand(Ok(output)) = outputs[0].value() else {
            panic!("expected submission output");
        };

        assert_eq!(output.order.contract_id(), AAPL_ID);
        assert_eq!(output.order.side(), OrderSide::Buy);
        assert_eq!(output.order.quantity(), Decimal::new(5, 0));
    }

    #[tokio::test]
    async fn submit_sell_order() {
        let agent = create_agent(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                OrderSide::Sell,
                OrderType::Market,
                Decimal::new(5, 0),
            ))]))],
            default_stub().with_submitted_order(canned_order(
                OrderSide::Sell,
                OrderType::Market,
                Decimal::new(5, 0),
            )),
            default_executor_config(),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;

        yield_now().await;

        let ToolOutput::OrderSubmissionCommand(Ok(output)) = outputs[0].value() else {
            panic!("expected submission output");
        };

        assert_eq!(output.order.side(), OrderSide::Sell);
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn small_portfolio_stub(
        cash: Decimal,
        msft_quantity: Decimal,
        close_price: Decimal,
    ) -> StubBrokerClient {
        StubBrokerClient::new()
            .with_contracts(vec![aapl_contract(), msft_contract()])
            .with_subscribed_contracts([AAPL_ID].into())
            .with_portfolio(Portfolio::new(
                usd_cash(cash),
                [(
                    MSFT_ID,
                    Position::new(msft_quantity, Decimal::new(100_00, 2)),
                )]
                .into(),
            ))
            .with_market_data(AAPL_ID, aapl_market_data(close_price))
            .with_market_data(MSFT_ID, msft_market_data(close_price))
    }

    #[tokio::test]
    async fn reject_buy_order_exceeding_position_ratio() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let agent = create_agent(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(100_00, 2),
                },
                Decimal::new(2, 0),
            ))]))],
            small_portfolio_stub(
                Decimal::new(500_00, 2),
                Decimal::new(5, 0),
                Decimal::new(100_00, 2),
            ),
            test_executor_config(
                [Currency::Usd].into(),
                Decimal::new(10, 2),
                Decimal::new(5, 2),
            ),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = outputs[0].value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("position size exceeded"));
    }

    #[tokio::test]
    async fn submit_buy_order_at_position_ratio_limit() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let order_type = OrderType::Limit {
            price: Decimal::new(100_00, 2),
        };
        #[expect(clippy::inconsistent_digit_grouping)]
        let agent = create_agent(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                OrderSide::Buy,
                order_type,
                Decimal::new(1, 0),
            ))]))],
            small_portfolio_stub(
                Decimal::new(500_00, 2),
                Decimal::new(5, 0),
                Decimal::new(100_00, 2),
            )
            .with_submitted_order(canned_order(
                OrderSide::Buy,
                order_type,
                Decimal::new(1, 0),
            )),
            test_executor_config(
                [Currency::Usd].into(),
                Decimal::new(10, 2),
                Decimal::new(5, 2),
            ),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;
        yield_now().await;

        assert!(matches!(
            outputs[0].value(),
            ToolOutput::OrderSubmissionCommand(Ok(_))
        ));
    }

    #[tokio::test]
    async fn reject_order_with_short_rationale() {
        let agent = create_agent(
            vec![Ok(ai_response(vec![tool_input(
                ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                    order: OrderValue::new(
                        AAPL_ID,
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(40000, 2),
                        },
                        Decimal::new(5, 0),
                        TimeInForce::FillOrKill,
                    ),
                    rationale: "Buy now".into(),
                }),
            )]))],
            default_stub(),
            default_executor_config(),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = outputs[0].value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("rationale too short"));
    }

    #[tokio::test]
    async fn dispatch_concurrent_tool_inputs() {
        let agent = create_agent(
            vec![Ok(ai_response(vec![
                tool_input(ToolInput::PortfolioQuery),
                tool_input(ToolInput::MarketDataQuery(MarketDataInput {
                    contract_id: AAPL_ID,
                })),
            ]))],
            default_stub(),
            default_executor_config(),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();

        assert_eq!(response.inputs().len(), 2);

        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;

        assert_eq!(outputs.len(), 2);
        assert!(matches!(
            outputs[0].value(),
            ToolOutput::PortfolioQuery(Ok(_))
        ));
        assert!(matches!(
            outputs[1].value(),
            ToolOutput::MarketDataQuery(Ok(_))
        ));
    }

    #[tokio::test]
    async fn reject_buy_order_with_insufficient_cash_reserve() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let agent = create_agent(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(100_00, 2),
                },
                Decimal::new(1, 0),
            ))]))],
            small_portfolio_stub(
                Decimal::new(100_00, 2),
                Decimal::new(3, 0),
                Decimal::new(100_00, 2),
            ),
            test_executor_config(
                [Currency::Usd].into(),
                Decimal::new(50, 2),
                Decimal::new(50, 2),
            ),
        )
        .await;

        let response = agent.ai_client.send("", &[]).await.unwrap();
        let outputs = join_all(
            response
                .inputs()
                .iter()
                .map(|input| agent.executor.execute(input)),
        )
        .await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = outputs[0].value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("insufficient cash reserve"));
    }

    #[tokio::test]
    async fn fail_run_on_send_error() {
        let agent = Agent::new(
            create_executor(default_stub(), default_executor_config()).await,
            Box::new(StubAiClient::new(vec![Err(AiClientError::new(
                "transient error",
            ))])),
            "test_agent".into(),
            "test_role".into(),
            &opentelemetry::global::meter("hathaway"),
        );

        let error = agent.run().await.unwrap_err();

        assert!(error.to_string().contains("transient error"));
    }

    #[tokio::test]
    async fn forward_cycle_outputs_to_next_send() {
        let ai_client = StubAiClient::new(vec![
            Ok(ai_response(vec![tool_input(ToolInput::PortfolioQuery)])),
            Ok(ai_response(vec![sleep_input(0)])),
        ]);
        let received_outputs = ai_client.received_outputs();
        let agent = Agent::new(
            create_executor(default_stub(), default_executor_config()).await,
            Box::new(ai_client),
            "test_agent".into(),
            "test_role".into(),
            &opentelemetry::global::meter("hathaway"),
        );

        agent.run().await.unwrap_err();

        let received = received_outputs.lock().await;

        assert_eq!(received.len(), 3);
        assert!(received[0].is_empty());
        assert_eq!(received[1].len(), 1);
        assert!(matches!(
            received[1][0].value(),
            ToolOutput::PortfolioQuery(Ok(_))
        ));
        assert_eq!(received[2].len(), 1);
        assert_eq!(*received[2][0].value(), ToolOutput::SleepCommand(Ok(())));
    }

    #[tokio::test]
    async fn increment_cycles_counter_per_iteration() {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, SdkMeterProvider,
            data::{AggregatedMetrics, MetricData},
        };

        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let ai_client = StubAiClient::new(vec![
            Ok(ai_response(vec![tool_input(ToolInput::PortfolioQuery)])),
            Ok(ai_response(vec![sleep_input(0)])),
            Ok(ai_response(vec![tool_input(ToolInput::PortfolioQuery)])),
        ]);
        let received_outputs = ai_client.received_outputs();
        let agent = Agent::new(
            create_executor(default_stub(), default_executor_config()).await,
            Box::new(ai_client),
            "test_agent".into(),
            "test_role".into(),
            &provider.meter("test"),
        );

        agent.run().await.unwrap_err();
        provider.force_flush().unwrap();

        let received = received_outputs.lock().await;

        assert_eq!(received.len(), 4);
        assert!(received[0].is_empty());
        assert!(matches!(
            received[1][0].value(),
            ToolOutput::PortfolioQuery(Ok(_))
        ));
        assert_eq!(*received[2][0].value(), ToolOutput::SleepCommand(Ok(())));
        assert!(matches!(
            received[3][0].value(),
            ToolOutput::PortfolioQuery(Ok(_))
        ));

        let finished_metrics = exporter.get_finished_metrics().expect("metrics exported");
        let points = finished_metrics
            .iter()
            .flat_map(|resource_metrics| resource_metrics.scope_metrics())
            .flat_map(|scope_metrics| scope_metrics.metrics())
            .filter(|metric| metric.name() == "cycles")
            .filter_map(|metric| match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => Some(sum),
                _ => None,
            })
            .flat_map(|sum| sum.data_points())
            .collect::<Vec<_>>();

        assert_eq!(points.iter().map(|point| point.value()).sum::<u64>(), 3);

        for point in &points {
            assert_eq!(
                point
                    .attributes()
                    .map(|kv| (kv.key.as_str().to_owned(), kv.value.as_str().into_owned()))
                    .collect::<BTreeMap<_, _>>(),
                [
                    ("agent".to_owned(), "test_agent".to_owned()),
                    ("role".to_owned(), "test_role".to_owned()),
                ]
                .into(),
            );
        }
    }
}
