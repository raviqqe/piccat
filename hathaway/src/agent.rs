//! An agent.

mod config;

pub use self::config::AgentConfig;
use crate::{Error, ai_client::AiClient, timer::Timer, tool_executor::ToolExecutor};
use alloc::sync::Arc;
use futures::future::join_all;
use tracing::{error, info};

/// An agent.
pub struct Agent {
    executor: ToolExecutor,
    ai_client: Box<dyn AiClient + Send + Sync>,
    timer: Arc<dyn Timer + Send + Sync>,
    config: AgentConfig,
}

impl Agent {
    /// Creates an agent.
    pub fn new(
        executor: ToolExecutor,
        ai_client: Box<dyn AiClient + Send + Sync>,
        timer: Arc<dyn Timer + Send + Sync>,
        config: AgentConfig,
    ) -> Self {
        Self {
            executor,
            ai_client,
            timer,
            config,
        }
    }

    /// Runs a loop.
    pub async fn run(&self) -> Result<(), Error> {
        info!("starting agentic loop");

        let mut outputs = vec![];

        loop {
            outputs = match self.ai_client.send(&outputs).await {
                Ok(inputs) => {
                    info!(inputs = inputs.len(), "received tool inputs");

                    // TODO Make tool execution asynchronous.
                    let outputs =
                        join_all(inputs.iter().map(|input| self.executor.execute(input))).await;

                    info!(monotonic_counter.cycle.successes = 1, "cycle succeeded");

                    outputs
                }
                Err(error) => {
                    error!(monotonic_counter.cycle.errors = 1, %error, "AI client error");
                    info!(
                        backoff_seconds = self.config.error_backoff().as_secs_f64(),
                        "backing off",
                    );

                    self.timer.sleep(self.config.error_backoff()).await;

                    Default::default()
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Broker, Contract, ContractId, ContractStore, ContractValue, Currency, OrderSide, OrderType,
        OrderValue, Portfolio, Position, PriceTickStore, SizeTickStore, Tick, TickType, TickValue,
        TursoContractStore, TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore,
        ai_client::StubAiClient,
        broker_client::StubBrokerClient,
        job_processor::JobProcessor,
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
    use tokio::{task::yield_now, time::Duration};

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

    fn other_contract() -> Contract {
        Contract::restore(
            ContractId::new(2),
            "MSFT".into(),
            Currency::Usd,
            "SMART".into(),
        )
    }

    fn usd_cash(amount: Decimal) -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, amount)].into()
    }

    fn sample_portfolio() -> Portfolio {
        Portfolio::new(
            usd_cash(Decimal::new(100_000_00, 2)),
            vec![Position::new(
                sample_contract().id(),
                Decimal::new(10, 0),
                Decimal::new(15000, 2),
            )],
        )
    }

    fn sample_price_ticks() -> Vec<(ContractId, Tick)> {
        let time = sample_time();
        let id = sample_contract().id();

        vec![
            (
                id,
                Tick::new(
                    TickType::Open,
                    TickValue::Price(Decimal::new(14900, 2)),
                    time,
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::High,
                    TickValue::Price(Decimal::new(15200, 2)),
                    time,
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::Low,
                    TickValue::Price(Decimal::new(14850, 2)),
                    time,
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(15100, 2)),
                    time,
                ),
            ),
        ]
    }

    fn sample_size_ticks() -> Vec<(ContractId, Tick)> {
        let time = sample_time();

        vec![(
            sample_contract().id(),
            Tick::new(
                TickType::Volume,
                TickValue::Size(Decimal::new(1_000_000, 0)),
                time,
            ),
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
        ToolInput::SubmitOrder(OrderSubmissionInput {
            order: OrderValue::new(ContractId::new(contract_id), side, order_type, quantity),
            rationale: "Strong cloud revenue growth and expanding enterprise adoption drive upside potential".into(),
        })
    }

    fn sleep_input(seconds: u64) -> ToolCall<ToolInput> {
        tool_input(ToolInput::Sleep(SleepInput {
            duration: Duration::from_secs(seconds),
        }))
    }

    async fn create_agent(
        responses: Vec<Result<Vec<ToolCall<ToolInput>>, crate::AiClientError>>,
    ) -> (Agent, Arc<StubBrokerClient>) {
        create_agent_with_broker(
            responses,
            sample_portfolio(),
            sample_price_ticks(),
            sample_size_ticks(),
            default_executor_config(),
        )
        .await
    }

    async fn create_agent_with_broker(
        responses: Vec<Result<Vec<ToolCall<ToolInput>>, crate::AiClientError>>,
        portfolio: Portfolio,
        price_ticks: Vec<(ContractId, Tick)>,
        size_ticks: Vec<(ContractId, Tick)>,
        executor_config: ToolExecutorConfig,
    ) -> (Agent, Arc<StubBrokerClient>) {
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

        let client = Arc::new(StubBrokerClient::new(portfolio, vec![]));
        let timer = Arc::new(StubTimer::new(vec![]));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        let broker = Broker::new(
            client.clone(),
            Arc::new(contract_store),
            price_tick_store.clone(),
            size_tick_store.clone(),
            Arc::new(JobProcessor::new()),
        );

        broker
            .subscribe_contracts(&[sample_contract().id()].into())
            .await
            .unwrap();

        let executor = ToolExecutor::new(
            broker,
            timer.clone(),
            Arc::new(TursoTradeStore::new(database)),
            "SMART",
            executor_config,
        );

        for (contract_id, tick) in price_ticks {
            price_tick_store
                .create(
                    contract_id,
                    &Tick::new(tick.r#type(), tick.value(), Utc::now()),
                )
                .await
                .unwrap();
        }

        for (contract_id, tick) in size_ticks {
            size_tick_store
                .create(
                    contract_id,
                    &Tick::new(tick.r#type(), tick.value(), Utc::now()),
                )
                .await
                .unwrap();
        }

        (
            Agent::new(
                executor,
                Box::new(StubAiClient::new(responses)),
                timer,
                AgentConfig::new(Duration::from_secs(300)),
            ),
            client,
        )
    }

    #[tokio::test]
    async fn execute_hold_cycle() {
        let (agent, client) = create_agent(vec![
            Ok(vec![tool_input(ToolInput::QueryPortfolio)]),
            Ok(vec![sleep_input(300)]),
        ])
        .await;

        let inputs = agent.ai_client.send(&[]).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;

        assert!(matches!(
            outputs[0].value(),
            ToolOutput::QueryPortfolio(Ok(_))
        ));

        let inputs = agent.ai_client.send(&outputs).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;

        assert_eq!(*outputs[0].value(), ToolOutput::Sleep(Ok(())));
        assert!(client.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn execute_buy_order() {
        let (agent, client) = create_agent(vec![Ok(vec![tool_input(submit_order_value(
            1,
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(40000, 2),
            },
            Decimal::new(5, 0),
        ))])])
        .await;

        let inputs = agent.ai_client.send(&[]).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;
        yield_now().await;

        let ToolOutput::SubmitOrder(Ok(output)) = outputs[0].value() else {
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
        let (agent, client) = create_agent(vec![Ok(vec![tool_input(submit_order_value(
            1,
            OrderSide::Sell,
            OrderType::Market,
            Decimal::new(5, 0),
        ))])])
        .await;

        let inputs = agent.ai_client.send(&[]).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;
        yield_now().await;

        assert!(matches!(outputs[0].value(), ToolOutput::SubmitOrder(Ok(_))));

        let submitted = client.submitted_orders().await;

        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].side(), OrderSide::Sell);
    }

    fn close_price_tick(price: Decimal) -> (ContractId, Tick) {
        (
            sample_contract().id(),
            Tick::new(TickType::Close, TickValue::Price(price), sample_time()),
        )
    }

    #[tokio::test]
    async fn reject_buy_order_exceeding_position_ratio() {
        let (agent, client) = create_agent_with_broker(
            vec![Ok(vec![tool_input(submit_order_value(
                1,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(10000, 2),
                },
                Decimal::new(2, 0),
            ))])],
            Portfolio::new(
                usd_cash(Decimal::new(500_00, 2)),
                vec![Position::new(
                    sample_contract().id(),
                    Decimal::new(5, 0),
                    Decimal::new(100_00, 2),
                )],
            ),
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

        let inputs = agent.ai_client.send(&[]).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;

        let ToolOutput::SubmitOrder(Err(error)) = outputs[0].value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("position size exceeded"));
        assert!(client.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn submit_buy_order_at_position_ratio_limit() {
        let (agent, client) = create_agent_with_broker(
            vec![Ok(vec![tool_input(submit_order_value(
                1,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(10000, 2),
                },
                Decimal::new(1, 0),
            ))])],
            Portfolio::new(
                usd_cash(Decimal::new(500_00, 2)),
                vec![Position::new(
                    other_contract().id(),
                    Decimal::new(5, 0),
                    Decimal::new(100_00, 2),
                )],
            ),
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

        let inputs = agent.ai_client.send(&[]).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;
        yield_now().await;

        assert!(matches!(outputs[0].value(), ToolOutput::SubmitOrder(Ok(_))));
        assert_eq!(client.submitted_orders().await.len(), 1);
    }

    #[tokio::test]
    async fn reject_order_with_short_rationale() {
        let (agent, client) = create_agent(vec![Ok(vec![tool_input(ToolInput::SubmitOrder(
            OrderSubmissionInput {
                order: OrderValue::new(
                    ContractId::new(1),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(40000, 2),
                    },
                    Decimal::new(5, 0),
                ),
                rationale: "Buy now".into(),
            },
        ))])])
        .await;

        let inputs = agent.ai_client.send(&[]).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;

        let ToolOutput::SubmitOrder(Err(error)) = outputs[0].value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("rationale too short"));
        assert!(client.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn execute_concurrent_tool_inputs() {
        let (agent, _) = create_agent(vec![Ok(vec![
            tool_input(ToolInput::QueryPortfolio),
            tool_input(ToolInput::QueryMarketData(MarketDataInput {
                contract_id: ContractId::new(1),
            })),
        ])])
        .await;

        let inputs = agent.ai_client.send(&[]).await.unwrap();

        assert_eq!(inputs.len(), 2);

        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;

        assert_eq!(outputs.len(), 2);
        assert!(matches!(
            outputs[0].value(),
            ToolOutput::QueryPortfolio(Ok(_))
        ));
        assert!(matches!(
            outputs[1].value(),
            ToolOutput::QueryMarketData(Ok(_))
        ));
    }

    #[tokio::test]
    async fn reject_buy_order_with_insufficient_cash_reserve() {
        let (agent, client) = create_agent_with_broker(
            vec![Ok(vec![tool_input(submit_order_value(
                1,
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(10000, 2),
                },
                Decimal::new(1, 0),
            ))])],
            Portfolio::new(
                usd_cash(Decimal::new(100_00, 2)),
                vec![Position::new(
                    ContractId::new(0),
                    Decimal::new(3, 0),
                    Decimal::new(100_00, 2),
                )],
            ),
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

        let inputs = agent.ai_client.send(&[]).await.unwrap();
        let outputs = join_all(inputs.iter().map(|input| agent.executor.execute(input))).await;

        let ToolOutput::SubmitOrder(Err(error)) = outputs[0].value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("insufficient cash reserve"));
        assert!(client.submitted_orders().await.is_empty());
    }
}
