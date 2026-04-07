//! A tool executor.

mod config;

pub use self::config::ToolExecutorConfig;
use crate::{
    Contract, ContractId, MarketData, OrderSide, OrderSubmission, OrderType, OrderValue, Portfolio,
    Position,
    broker::{Broker, BrokerError},
    timer::Timer,
    tool::{
        MarketDataInput, OrderStatusInput, OrderStatusOutput, OrderSubmissionInput, SleepInput,
        ToolError, ToolInput, ToolInputValue, ToolOutput, ToolOutputValue,
    },
    trade_store::TradeStore,
};
use alloc::{collections::BTreeSet, sync::Arc};
use futures::future::join_all;
use rust_decimal::Decimal;
use std::collections::HashMap;
use tokio::try_join;
use tracing::{info, warn};

/// A tool executor.
pub struct ToolExecutor {
    broker: Broker,
    timer: Arc<dyn Timer + Send + Sync>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    contract_ids: BTreeSet<ContractId>,
    config: ToolExecutorConfig,
}

impl ToolExecutor {
    /// Creates a tool executor.
    pub async fn new(
        broker: Broker,
        timer: Arc<dyn Timer + Send + Sync>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        symbols: &[String],
        exchange: &str,
        config: ToolExecutorConfig,
    ) -> Result<Self, BrokerError> {
        // TODO Support dynamic contracts.
        let contracts = join_all(
            symbols
                .iter()
                .map(|symbol| broker.find_contract(symbol, config.currency(), exchange)),
        )
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

        let contract_ids = contracts.iter().map(Contract::id).collect::<BTreeSet<_>>();

        broker.subscribe_contracts(&contract_ids).await?;

        Ok(Self {
            broker,
            timer,
            trade_store,
            contract_ids,
            config,
        })
    }

    /// Executes a tool.
    pub async fn execute(&self, input: &ToolInput) -> ToolOutput {
        info!(
            tool = input.value().name(),
            id = input.id(),
            "executing tool",
        );

        ToolOutput::new(
            input.id().into(),
            match input.value() {
                ToolInputValue::QueryPortfolio => {
                    ToolOutputValue::QueryPortfolio(self.portfolio().await)
                }
                ToolInputValue::QueryMarketData(value) => {
                    ToolOutputValue::QueryMarketData(self.market_data(value).await)
                }
                ToolInputValue::QueryOrderStatus(value) => {
                    ToolOutputValue::QueryOrderStatus(self.order_status(value).await)
                }
                ToolInputValue::SubmitOrder(value) => {
                    ToolOutputValue::SubmitOrder(self.submit_order(value).await)
                }
                ToolInputValue::Sleep(value) => ToolOutputValue::Sleep(self.sleep(value).await),
            },
        )
    }

    async fn portfolio(&self) -> Result<Box<Portfolio>, ToolError> {
        info!(contracts = self.contract_ids.len(), "querying portfolio");

        Ok(self.broker.portfolio(&self.contract_ids).await?.into())
    }

    // TODO Refactor this?
    async fn market_data(&self, input: &MarketDataInput) -> Result<Box<MarketData>, ToolError> {
        info!(contract_id = %input.contract_id, "querying market data");

        Ok(self
            .broker
            .market_data(&[input.contract_id].into())
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| ToolError::Execution("no market data available".into()))?
            .into())
    }

    async fn order_status(
        &self,
        input: &OrderStatusInput,
    ) -> Result<Box<OrderStatusOutput>, ToolError> {
        info!(order_id = %input.order_id, "querying order status");

        if let Some((order, submission)) = self.trade_store.order_submission(input.order_id).await?
        {
            Ok(OrderStatusOutput {
                order,
                result: submission.result().cloned(),
            }
            .into())
        } else {
            Err(ToolError::Execution(format!(
                "order {} not found",
                input.order_id
            )))
        }
    }

    async fn submit_order(
        &self,
        input: &OrderSubmissionInput,
    ) -> Result<Box<OrderStatusOutput>, ToolError> {
        info!(
            contract_id = %input.order.contract_id(),
            side = %input.order.side(),
            r#type = %input.order.r#type(),
            quantity = %input.order.quantity(),
            "submitting order",
        );

        if input.rationale.chars().count() < self.config.min_rationale_length() {
            return Err(ToolError::Execution(format!(
                "rationale too short ({} characters, minimum {})",
                input.rationale.chars().count(),
                self.config.min_rationale_length(),
            )));
        }

        self.validate_order(&input.order).await?;

        let order = self.trade_store.create_order(&input.order).await?;

        // TODO Remove this.
        self.trade_store
            .create_order_submission(&OrderSubmission::new(order.id()))
            .await?;

        info!(
            monotonic_counter.orders.submitted = 1,
            side = %order.side(),
            contract_id = %order.contract_id(),
            "order submitted",
        );

        let result = self
            .broker
            .submit_order(&order)
            .await
            .map_err(|error| error.to_string());

        self.trade_store
            .update_order_submission(order.id(), &result)
            .await?;

        match &result {
            Ok(fulfillment) => info!(
                monotonic_counter.orders.fulfilled = 1,
                side = %order.side(),
                type = %order.r#type(),
                quantity = %order.quantity(),
                contract_id = %order.contract_id(),
                price = %fulfillment.price(),
                "order fulfilled",
            ),
            Err(error) => {
                warn!(
                    monotonic_counter.orders.failed = 1,
                    contract_id = %order.contract_id(),
                    %error,
                    "order failed",
                );
            }
        }

        Ok(OrderStatusOutput {
            order,
            result: Some(result),
        }
        .into())
    }

    async fn validate_order(&self, order: &OrderValue) -> Result<(), ToolError> {
        if order.side() == OrderSide::Sell {
            return Ok(());
        }

        let contract_ids = self
            .contract_ids
            .iter()
            .copied()
            .chain([order.contract_id()])
            .collect::<BTreeSet<_>>();

        let (portfolio, market_data) = try_join!(
            self.broker.portfolio(&contract_ids),
            self.broker.market_data(&contract_ids),
        )?;

        let market_data = market_data
            .iter()
            .filter_map(|data| Some((data.contract_id(), data.last().or(data.close())?)))
            .collect::<HashMap<_, _>>();

        // TODO Cache these computation.
        let cash = portfolio
            .cash()
            .get(self.config.currency())
            .copied()
            .unwrap_or(Decimal::ZERO);
        let total_value = cash
            + portfolio
                .positions()
                .values()
                .map(|position| Self::position_value(position, &market_data))
                .sum::<Decimal>();

        if total_value == Decimal::ZERO {
            return Ok(());
        }

        let order_value = order.quantity() * Self::reference_price(order, &market_data)?;
        let ratio = (portfolio
            .position(order.contract_id())
            .map(|position| Self::position_value(position, &market_data))
            .unwrap_or_default()
            + order_value)
            / total_value;

        if ratio > self.config.max_position_ratio() {
            return Err(ToolError::Execution(format!(
                "position size exceeded: {ratio} > {}",
                self.config.max_position_ratio(),
            )));
        }

        let cash_ratio = (cash - order_value) / total_value;

        if cash_ratio < self.config.min_cash_reserve_ratio() {
            return Err(ToolError::Execution(format!(
                "insufficient cash reserve: {cash_ratio} < {}",
                self.config.min_cash_reserve_ratio(),
            )));
        }

        Ok(())
    }

    fn position_value(position: &Position, market_data: &HashMap<ContractId, Decimal>) -> Decimal {
        market_data
            .get(&position.contract_id())
            .map(|&price| position.market_value(price))
            .unwrap_or_else(|| position.cost_basis())
    }

    fn reference_price(
        order: &OrderValue,
        market_data: &HashMap<ContractId, Decimal>,
    ) -> Result<Decimal, ToolError> {
        Ok(match order.r#type() {
            OrderType::Limit { price } => price,
            OrderType::Market => *market_data.get(&order.contract_id()).ok_or_else(|| {
                ToolError::Execution(format!("market data missing for {}", order.contract_id()))
            })?,
        })
    }

    async fn sleep(&self, input: &SleepInput) -> Result<(), ToolError> {
        info!(duration = ?input.duration, "sleeping");

        self.timer.sleep(input.duration).await;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Contract, OrderSide, OrderType, OrderValue, Portfolio, Position, Tick, TickType, TickValue,
        broker_client::StubBrokerClient, contract_store::FakeContractStore,
        job_processor::JobProcessor, price_tick_store::FakePriceTickStore,
        size_tick_store::FakeSizeTickStore, timer::StubTimer, trade_store::FakeTradeStore,
    };
    use chrono::{DateTime, Utc};
    use core::time::Duration;
    use rust_decimal::Decimal;

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_contract() -> Contract {
        Contract::restore(
            ContractId::new(1),
            "AAPL".into(),
            "USD".into(),
            "SMART".into(),
        )
    }

    fn sample_portfolio() -> Portfolio {
        Portfolio::new(
            [("USD".into(), Decimal::new(100_000_00, 2))].into(),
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

        vec![(
            id,
            Tick::new(
                TickType::Close,
                TickValue::Price(Decimal::new(15100, 2)),
                time,
            ),
        )]
    }

    async fn create_executor() -> (ToolExecutor, Arc<FakeTradeStore>) {
        let store = Arc::new(FakeTradeStore::new());
        let executor = ToolExecutor::new(
            Broker::new(
                Arc::new(StubBrokerClient::new(sample_portfolio(), vec![])),
                Arc::new(FakeContractStore::new(vec![sample_contract()])),
                Arc::new(FakePriceTickStore::new(sample_price_ticks())),
                Arc::new(FakeSizeTickStore::new(vec![])),
                Arc::new(JobProcessor::new()),
            ),
            Arc::new(StubTimer::new(vec![])),
            store.clone(),
            &["AAPL".into()],
            "SMART",
            ToolExecutorConfig::new("USD".into(), 50, Decimal::new(5, 2), Decimal::new(5, 2)),
        )
        .await
        .unwrap();

        (executor, store)
    }

    #[tokio::test]
    async fn execute_query_portfolio() {
        let (executor, _) = create_executor().await;
        let input = ToolInput::new("call-1".into(), ToolInputValue::QueryPortfolio);

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-1");

        let ToolOutputValue::QueryPortfolio(Ok(portfolio)) = output.value() else {
            panic!("expected portfolio");
        };
        assert!(portfolio.cash().contains_key("USD"));
    }

    #[tokio::test]
    async fn execute_query_market_data() {
        let (executor, _) = create_executor().await;
        let input = ToolInput::new(
            "call-2".into(),
            ToolInputValue::QueryMarketData(MarketDataInput {
                contract_id: ContractId::new(1),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-2");

        let ToolOutputValue::QueryMarketData(Ok(data)) = output.value() else {
            panic!("expected market data");
        };
        assert_eq!(data.contract_id(), ContractId::new(1));
    }

    #[tokio::test]
    async fn execute_query_order_status_not_found() {
        let (executor, _) = create_executor().await;
        let input = ToolInput::new(
            "call-4".into(),
            ToolInputValue::QueryOrderStatus(OrderStatusInput {
                order_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7".parse().unwrap(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutputValue::QueryOrderStatus(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("not found"));
    }

    #[tokio::test]
    async fn execute_submit_order() {
        let (executor, store) = create_executor().await;
        let input = ToolInput::new(
            "call-submit".into(),
            ToolInputValue::SubmitOrder(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutputValue::SubmitOrder(Ok(status)) = output.value() else {
            panic!("expected submit order success");
        };

        let Some(Ok(fulfillment)) = status.result.as_ref() else {
            panic!("expected fulfillment");
        };
        assert_eq!(fulfillment.price(), Decimal::new(150_00, 2));

        let query = ToolInput::new(
            "call-status".into(),
            ToolInputValue::QueryOrderStatus(OrderStatusInput {
                order_id: status.order.id(),
            }),
        );
        let query_output = executor.execute(&query).await;
        let ToolOutputValue::QueryOrderStatus(Ok(queried)) = query_output.value() else {
            panic!("expected queried status");
        };
        assert_eq!(queried.order.id(), status.order.id());
        assert!(matches!(queried.result, Some(Ok(_))));

        let submissions = store
            .order_submissions(
                DateTime::<Utc>::MIN_UTC,
                DateTime::parse_from_rfc3339("9999-12-31T00:00:00Z")
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        assert_eq!(submissions.len(), 1);
    }

    #[tokio::test]
    async fn reject_submit_order_with_short_rationale() {
        let (executor, _) = create_executor().await;
        let input = ToolInput::new(
            "call-short".into(),
            ToolInputValue::SubmitOrder(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                ),
                rationale: "Too short".into(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutputValue::SubmitOrder(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("rationale too short"));
    }

    #[tokio::test]
    async fn skip_validation_for_empty_portfolio() {
        let store = Arc::new(FakeTradeStore::new());
        let executor = ToolExecutor::new(
            Broker::new(
                Arc::new(StubBrokerClient::new(
                    Portfolio::new([].into(), vec![]),
                    vec![],
                )),
                Arc::new(FakeContractStore::new(vec![sample_contract()])),
                Arc::new(FakePriceTickStore::new(sample_price_ticks())),
                Arc::new(FakeSizeTickStore::new(vec![])),
                Arc::new(JobProcessor::new()),
            ),
            Arc::new(StubTimer::new(vec![])),
            store,
            &["AAPL".into()],
            "SMART",
            ToolExecutorConfig::new("USD".into(), 50, Decimal::new(5, 2), Decimal::new(5, 2)),
        )
        .await
        .unwrap();

        let input = ToolInput::new(
            "call-empty".into(),
            ToolInputValue::SubmitOrder(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        );

        let output = executor.execute(&input).await;

        assert!(matches!(
            output.value(),
            ToolOutputValue::SubmitOrder(Ok(_))
        ));
    }

    #[tokio::test]
    async fn skip_validation_for_sell_order() {
        let (executor, _) = create_executor().await;
        let input = ToolInput::new(
            "call-sell".into(),
            ToolInputValue::SubmitOrder(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Sell,
                    OrderType::Market,
                    Decimal::new(1, 0),
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutputValue::SubmitOrder(Ok(status)) = output.value() else {
            panic!("expected sell success");
        };
        assert_eq!(status.order.side(), OrderSide::Sell);
    }

    #[tokio::test]
    async fn execute_sleep() {
        let timer = Arc::new(StubTimer::new(vec![]));
        let executor = ToolExecutor::new(
            Broker::new(
                Arc::new(StubBrokerClient::new(sample_portfolio(), vec![])),
                Arc::new(FakeContractStore::new(vec![sample_contract()])),
                Arc::new(FakePriceTickStore::new(vec![])),
                Arc::new(FakeSizeTickStore::new(vec![])),
                Arc::new(JobProcessor::new()),
            ),
            timer.clone(),
            Arc::new(FakeTradeStore::new()),
            &["AAPL".into()],
            "SMART",
            ToolExecutorConfig::new("USD".into(), 50, Decimal::new(5, 2), Decimal::new(5, 2)),
        )
        .await
        .unwrap();
        let input = ToolInput::new(
            "call-6".into(),
            ToolInputValue::Sleep(SleepInput {
                duration: Duration::from_secs(300),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(*output.value(), ToolOutputValue::Sleep(Ok(())));
        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(300)]);
    }

    mod position_value {
        use super::*;

        #[test]
        fn use_market_price_when_available() {
            assert_eq!(
                ToolExecutor::position_value(
                    &Position::new(
                        ContractId::new(0),
                        Decimal::new(5, 0),
                        Decimal::new(140_00, 2),
                    ),
                    &[(ContractId::new(0), Decimal::new(150_00, 2))]
                        .into_iter()
                        .collect(),
                ),
                Decimal::new(750_00, 2),
            );
        }

        #[test]
        fn fall_back_to_cost_basis_without_market_data() {
            assert_eq!(
                ToolExecutor::position_value(
                    &Position::new(
                        ContractId::new(0),
                        Decimal::new(5, 0),
                        Decimal::new(140_00, 2),
                    ),
                    &HashMap::new(),
                ),
                Decimal::new(700_00, 2),
            );
        }
    }

    mod reference_price {
        use super::*;

        #[test]
        fn use_limit_price_for_limit_order() {
            assert_eq!(
                ToolExecutor::reference_price(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(400_00, 2),
                        },
                        Decimal::new(5, 0),
                    ),
                    &HashMap::new(),
                )
                .unwrap(),
                Decimal::new(400_00, 2),
            );
        }

        #[test]
        fn use_market_data_for_market_order() {
            assert_eq!(
                ToolExecutor::reference_price(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(3, 0),
                    ),
                    &[(ContractId::new(0), Decimal::new(150_00, 2))]
                        .into_iter()
                        .collect(),
                )
                .unwrap(),
                Decimal::new(150_00, 2),
            );
        }

        #[test]
        fn fail_for_market_order_without_market_data() {
            assert!(
                ToolExecutor::reference_price(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(1, 0),
                    ),
                    &HashMap::new(),
                )
                .is_err()
            );
        }
    }
}
