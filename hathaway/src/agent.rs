//! An agent.

use crate::{Error, ai_client::AiClient, tool_executor::ToolExecutor};
use alloc::sync::Arc;
use futures::future::join_all;
use opentelemetry::metrics::{Counter, Meter};
use tokio::sync::mpsc::UnboundedReceiver;
use tracing::info;

/// An agent.
pub struct Agent {
    executor: Arc<ToolExecutor>,
    ai_client: Box<dyn AiClient + Send + Sync>,
    cycles: Counter<u64>,
}

impl Agent {
    /// Creates an agent.
    pub fn new(
        executor: Arc<ToolExecutor>,
        ai_client: Box<dyn AiClient + Send + Sync>,
        meter: &Meter,
    ) -> Self {
        Self {
            executor,
            ai_client,
            cycles: meter.u64_counter("cycles").build(),
        }
    }

    /// Runs a loop.
    pub async fn run(&self, mut messages: UnboundedReceiver<String>) -> Result<(), Error> {
        // TODO Log an agent ID.
        info!("starting agentic loop");

        let mut outputs = vec![];

        loop {
            let response = self
                .ai_client
                .send(&Self::drain_messages(&mut messages), &outputs)
                .await?;

            info!(text = response.text(), "received text");
            info!(inputs = response.inputs().len(), "received tool inputs");

            outputs = join_all(
                response
                    .inputs()
                    .iter()
                    .map(|input| self.executor.execute(input)),
            )
            .await;

            self.cycles.add(1, &[]);
            info!("cycle finished");
        }
    }

    fn drain_messages(messages: &mut UnboundedReceiver<String>) -> String {
        let mut parts = vec![];

        while let Ok(message) = messages.try_recv() {
            parts.push(message);
        }

        parts.join("\n\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Broker, ClockTimer, Contract, ContractId, ContractStore, ContractValue, Currency,
        OrderSide, OrderType, OrderValue, Position, PriceTickStore, SizeTickStore, Tick, TickType,
        TimeInForce, TotalValueCalculator, TursoChatStore, TursoContractStore,
        TursoExternalOrderStore, TursoMemoryStore, TursoNewsStore, TursoPriceTickStore,
        TursoSizeTickStore, TursoTradeStore,
        agent_factory::AgentFactory,
        ai_client::{AiClientError, AiResponse, StubAiClient},
        ai_client_factory::StubAiClientFactory,
        broker_client::StubBrokerClient,
        job::{PermanentJobProcessor, TransientJobProcessor},
        store::turso::create_test_database,
        timer::StubTimer,
        tool::{
            MarketDataInput, OrderSubmissionInput, SleepInput, ToolCall, ToolInput, ToolOutput,
        },
        tool_executor::ToolExecutorConfig,
    };
    use alloc::collections::BTreeMap;
    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;
    use tokio::{sync::mpsc::unbounded_channel, task::yield_now, time::Duration};

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_contract() -> Contract {
        Contract::restore(
            ContractId::new(1),
            "AAPL".into(),
            Currency::Usd,
            "SMART".into(),
        )
    }

    fn usd_cash(amount: Decimal) -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, amount)].into()
    }

    fn sample_positions() -> BTreeMap<ContractValue, Position> {
        [(
            ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    fn sample_price_ticks() -> Vec<(ContractId, Tick<Decimal>)> {
        let time = sample_time();
        let id = sample_contract().id();

        vec![
            (id, Tick::new(TickType::Open, Decimal::new(14900, 2), time)),
            (id, Tick::new(TickType::High, Decimal::new(15200, 2), time)),
            (id, Tick::new(TickType::Low, Decimal::new(14850, 2), time)),
            (id, Tick::new(TickType::Close, Decimal::new(15100, 2), time)),
        ]
    }

    fn sample_size_ticks() -> Vec<(ContractId, Tick<u64>)> {
        vec![(
            sample_contract().id(),
            Tick::new(TickType::Volume, 1_000_000u64, sample_time()),
        )]
    }

    fn default_executor_config() -> ToolExecutorConfig {
        ToolExecutorConfig::new(
            [Currency::Usd].into(),
            50,
            Decimal::new(5, 2),
            Decimal::new(5, 2),
        )
    }

    fn tool_input(value: ToolInput) -> ToolCall<ToolInput> {
        ToolCall::new(format!("call-{}", value.name()), value)
    }

    fn submit_order_value(
        contract_id: u32,
        side: OrderSide,
        order_type: OrderType,
        quantity: Decimal,
    ) -> ToolInput {
        ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
            order: OrderValue::new(
                ContractId::new(contract_id),
                side,
                order_type,
                quantity,
                TimeInForce::FillOrKill,
            ),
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

    async fn create_agent(
        responses: Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>,
    ) -> (Agent, Arc<StubBrokerClient>) {
        create_agent_with_broker(
            responses,
            usd_cash(Decimal::new(100_000_00, 2)),
            sample_positions(),
            sample_price_ticks(),
            sample_size_ticks(),
            default_executor_config(),
        )
        .await
    }

    async fn create_test_executor(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
        price_ticks: Vec<(ContractId, Tick<Decimal>)>,
        size_ticks: Vec<(ContractId, Tick<u64>)>,
        executor_config: ToolExecutorConfig,
    ) -> (Arc<ToolExecutor>, Arc<StubBrokerClient>) {
        let database = create_test_database().await;
        let contract_store = TursoContractStore::new(database.clone());

        contract_store
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        let client = Arc::new(StubBrokerClient::new(cash, positions, vec![]));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        let timer = Arc::new(ClockTimer::new());
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let news_store = Arc::new(TursoNewsStore::new(database, timer.clone()));

        let broker = Arc::new(
            Broker::try_new(
                client.clone(),
                Arc::new(contract_store),
                price_tick_store.clone(),
                size_tick_store.clone(),
                external_order_store,
                news_store,
                Arc::new(TransientJobProcessor::new()),
                timer,
            )
            .await
            .unwrap(),
        );

        broker
            .subscribe_market_data(&[sample_contract().id()].into())
            .await
            .unwrap();

        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

        let meter = opentelemetry::global::meter("hathaway");

        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                Arc::new(StubTimer::new(vec![])),
                trade_store,
                memory_store,
                chat_store,
                AgentFactory::new(Arc::new(StubAiClientFactory::new(vec![])), 8, meter.clone()),
                Arc::new(PermanentJobProcessor::new()),
                executor_config,
                &meter,
            )
            .await
            .unwrap(),
        );

        for (contract_id, tick) in price_ticks {
            price_tick_store
                .create(
                    contract_id,
                    &[Tick::new(tick.r#type(), tick.value(), Utc::now())],
                )
                .await
                .unwrap();
        }

        for (contract_id, tick) in size_ticks {
            size_tick_store
                .create(
                    contract_id,
                    &[Tick::new(tick.r#type(), tick.value(), Utc::now())],
                )
                .await
                .unwrap();
        }

        (executor, client)
    }

    async fn create_agent_with_broker(
        responses: Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>,
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
        price_ticks: Vec<(ContractId, Tick<Decimal>)>,
        size_ticks: Vec<(ContractId, Tick<u64>)>,
        executor_config: ToolExecutorConfig,
    ) -> (Agent, Arc<StubBrokerClient>) {
        let (executor, client) =
            create_test_executor(cash, positions, price_ticks, size_ticks, executor_config).await;

        (
            Agent::new(
                executor,
                Box::new(StubAiClient::new(responses)),
                &opentelemetry::global::meter("hathaway"),
            ),
            client,
        )
    }

    #[tokio::test]
    async fn execute_hold_cycle() {
        let (agent, client) = create_agent(vec![
            Ok(ai_response(vec![tool_input(ToolInput::PortfolioQuery)])),
            Ok(ai_response(vec![sleep_input(300)])),
        ])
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
        assert!(client.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn execute_buy_order() {
        let (agent, client) =
            create_agent(vec![Ok(ai_response(vec![tool_input(submit_order_value(
                1,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(40000, 2),
                },
                Decimal::new(5, 0),
            ))]))])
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
        assert_eq!(output.order.contract_id(), sample_contract().id());
        assert_eq!(output.order.side(), OrderSide::Buy);
        assert_eq!(output.order.quantity(), Decimal::new(5, 0));

        let submitted = client.submitted_orders().await;

        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].contract_id(), sample_contract().id());
        assert_eq!(submitted[0].side(), OrderSide::Buy);
        assert_eq!(submitted[0].quantity(), Decimal::new(5, 0));
    }

    #[tokio::test]
    async fn execute_sell_order() {
        let (agent, client) = create_agent(vec![Ok(ai_response(vec![tool_input(
            submit_order_value(1, OrderSide::Sell, OrderType::Market, Decimal::new(5, 0)),
        )]))])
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

        let submitted = client.submitted_orders().await;

        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].side(), OrderSide::Sell);
    }

    fn close_price_tick(price: Decimal) -> (ContractId, Tick<Decimal>) {
        (
            sample_contract().id(),
            Tick::new(TickType::Close, price, sample_time()),
        )
    }

    #[tokio::test]
    async fn reject_buy_order_exceeding_position_ratio() {
        let (agent, client) = create_agent_with_broker(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                1,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(10000, 2),
                },
                Decimal::new(2, 0),
            ))]))],
            usd_cash(Decimal::new(500_00, 2)),
            [(
                ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
                Position::new(Decimal::new(5, 0), Decimal::new(100_00, 2)),
            )]
            .into(),
            vec![close_price_tick(Decimal::new(100_00, 2))],
            vec![],
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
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
        assert!(client.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn submit_buy_order_at_position_ratio_limit() {
        let (agent, client) = create_agent_with_broker(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                1,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(10000, 2),
                },
                Decimal::new(1, 0),
            ))]))],
            usd_cash(Decimal::new(500_00, 2)),
            [(
                ContractValue::new("MSFT".into(), Currency::Usd, "SMART".into()),
                Position::new(Decimal::new(5, 0), Decimal::new(100_00, 2)),
            )]
            .into(),
            vec![close_price_tick(Decimal::new(100_00, 2))],
            vec![],
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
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
        assert_eq!(client.submitted_orders().await.len(), 1);
    }

    #[tokio::test]
    async fn reject_order_with_short_rationale() {
        let (agent, client) = create_agent(vec![Ok(ai_response(vec![tool_input(
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    ContractId::new(1),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(40000, 2),
                    },
                    Decimal::new(5, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "Buy now".into(),
            }),
        )]))])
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
        assert!(client.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn execute_concurrent_tool_inputs() {
        let (agent, _) = create_agent(vec![Ok(ai_response(vec![
            tool_input(ToolInput::PortfolioQuery),
            tool_input(ToolInput::MarketDataQuery(MarketDataInput {
                contract_id: ContractId::new(1),
            })),
        ]))])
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
        let (agent, client) = create_agent_with_broker(
            vec![Ok(ai_response(vec![tool_input(submit_order_value(
                1,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(10000, 2),
                },
                Decimal::new(1, 0),
            ))]))],
            usd_cash(Decimal::new(100_00, 2)),
            [(
                ContractValue::new("MSFT".into(), Currency::Usd, "SMART".into()),
                Position::new(Decimal::new(3, 0), Decimal::new(100_00, 2)),
            )]
            .into(),
            vec![close_price_tick(Decimal::new(100_00, 2))],
            vec![],
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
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
        assert!(client.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn fail_run_on_send_error() {
        let (executor, _) = create_test_executor(
            usd_cash(Decimal::new(100_000_00, 2)),
            sample_positions(),
            sample_price_ticks(),
            sample_size_ticks(),
            default_executor_config(),
        )
        .await;

        let agent = Agent::new(
            executor,
            Box::new(StubAiClient::new(vec![Err(AiClientError::new(
                "transient error",
            ))])),
            &opentelemetry::global::meter("hathaway"),
        );

        let (_sender, receiver) = unbounded_channel();

        let error = agent.run(receiver).await.unwrap_err();

        assert!(error.to_string().contains("transient error"));
    }

    #[tokio::test]
    async fn forward_cycle_outputs_to_next_send() {
        let (executor, _) = create_test_executor(
            usd_cash(Decimal::new(100_000_00, 2)),
            sample_positions(),
            sample_price_ticks(),
            sample_size_ticks(),
            default_executor_config(),
        )
        .await;

        let ai_client = StubAiClient::new(vec![
            Ok(ai_response(vec![tool_input(ToolInput::PortfolioQuery)])),
            Ok(ai_response(vec![sleep_input(0)])),
        ]);
        let received_outputs = ai_client.received_outputs();

        let agent = Agent::new(
            executor,
            Box::new(ai_client),
            &opentelemetry::global::meter("hathaway"),
        );

        let (_sender, receiver) = unbounded_channel();

        agent.run(receiver).await.unwrap_err();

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
    async fn forward_queued_messages_to_next_send() {
        let (executor, _) = create_test_executor(
            usd_cash(Decimal::new(100_000_00, 2)),
            sample_positions(),
            sample_price_ticks(),
            sample_size_ticks(),
            default_executor_config(),
        )
        .await;

        let ai_client = StubAiClient::new(vec![Err(AiClientError::new("stop"))]);
        let received_texts = ai_client.received_texts();

        let agent = Agent::new(
            executor,
            Box::new(ai_client),
            &opentelemetry::global::meter("hathaway"),
        );

        let (sender, receiver) = unbounded_channel();
        sender.send("first".into()).unwrap();
        sender.send("second".into()).unwrap();

        agent.run(receiver).await.unwrap_err();

        let received = received_texts.lock().await;

        assert_eq!(received.as_slice(), &["first\n\nsecond"]);
    }
}
