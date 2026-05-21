//! A tool executor.

mod config;

pub use self::config::ToolExecutorConfig;
use crate::{
    ChatMessage, Contract, ContractId, Currency, MarketData, MarketDataHistory, MarketDepth,
    Memory, NewsArticle, OrderAnalysis, OrderFulfillment, OrderSide, OrderType, OrderValue,
    Portfolio, Position, TotalValueCalculator,
    agent_factory::AgentFactory,
    broker::{Broker, BrokerError},
    chat_store::ChatStore,
    job::PermanentJobProcessor,
    memory_store::MemoryStore,
    timer::Timer,
    tool::{
        ChatMessageListInput, ChatMessageSendInput, ContractNewsArticleInput,
        ContractNewsSubscriptionInput, ContractResolutionInput, ContractSearchInput,
        MarketDataHistoryInput, MarketDataInput, MarketDataSubscriptionInput, MarketDepthInput,
        MarketDepthSubscriptionInput, MarketDepthUnsubscriptionInput, MemoryCreationInput,
        MemoryDeletionInput, MemoryRecallInput, NewsArticleInput, OrderCancellationInput,
        OrderResultInput, OrderResultListInput, OrderResultOutput, OrderSubmissionInput,
        SleepInput, SubAgentMessageInput, SubAgentStartInput, SubAgentStartOutput,
        SubAgentStopInput, ToolCall, ToolError, ToolInput, ToolOutput,
    },
    trade_store::TradeStore,
};
use alloc::{collections::BTreeMap, sync::Arc};
use chrono::{DateTime, Utc};
use core::time::Duration;
use futures::{Stream, StreamExt, future::try_join_all, pin_mut};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use rust_decimal::Decimal;
use std::{collections::HashMap, time::Instant};
use tokio::try_join;
use tracing::{error, info, warn};
use uuid::Uuid;

struct Metrics {
    tools: Counter<u64>,
    tools_succeeded: Counter<u64>,
    tools_failed: Counter<u64>,
    tool_duration: Histogram<f64>,
    orders: Counter<u64>,
    orders_submitted: Counter<u64>,
    orders_failed: Counter<u64>,
    orders_fulfilled: Counter<u64>,
    orders_cancelled: Counter<u64>,
    order_quantity: Counter<f64>,
    order_quantity_submitted: Counter<f64>,
    order_quantity_failed: Counter<f64>,
    order_quantity_fulfilled: Counter<f64>,
    order_quantity_cancelled: Counter<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            tools: meter.u64_counter("tools").build(),
            tools_succeeded: meter.u64_counter("tools.succeeded").build(),
            tools_failed: meter.u64_counter("tools.failed").build(),
            tool_duration: meter.f64_histogram("tool.duration").with_unit("ms").build(),
            orders: meter.u64_counter("orders").build(),
            orders_submitted: meter.u64_counter("orders.submitted").build(),
            orders_failed: meter.u64_counter("orders.failed").build(),
            orders_fulfilled: meter.u64_counter("orders.fulfilled").build(),
            orders_cancelled: meter.u64_counter("orders.cancelled").build(),
            order_quantity: meter.f64_counter("order_quantity").build(),
            order_quantity_submitted: meter.f64_counter("order_quantity.submitted").build(),
            order_quantity_failed: meter.f64_counter("order_quantity.failed").build(),
            order_quantity_fulfilled: meter.f64_counter("order_quantity.fulfilled").build(),
            order_quantity_cancelled: meter.f64_counter("order_quantity.cancelled").build(),
        }
    }
}

/// A tool executor.
pub struct ToolExecutor {
    broker: Arc<Broker>,
    total_value_calculator: Arc<TotalValueCalculator>,
    timer: Arc<dyn Timer + Send + Sync>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    memory_store: Arc<dyn MemoryStore + Send + Sync>,
    chat_store: Arc<dyn ChatStore + Send + Sync>,
    agent_factory: Arc<AgentFactory>,
    config: ToolExecutorConfig,
    metrics: Arc<Metrics>,
}

impl ToolExecutor {
    /// Creates a tool executor.
    #[allow(clippy::too_many_arguments)]
    pub async fn try_new(
        broker: Arc<Broker>,
        total_value_calculator: Arc<TotalValueCalculator>,
        timer: Arc<dyn Timer + Send + Sync>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        memory_store: Arc<dyn MemoryStore + Send + Sync>,
        chat_store: Arc<dyn ChatStore + Send + Sync>,
        agent_factory: Arc<AgentFactory>,
        permanent_job_processor: Arc<PermanentJobProcessor>,
        config: ToolExecutorConfig,
        meter: &Meter,
    ) -> Result<Self, BrokerError> {
        let metrics = Arc::new(Metrics::new(meter));

        permanent_job_processor.spawn(Self::process_order_results(
            broker.order_results().await?,
            broker.clone(),
            trade_store.clone(),
            metrics.clone(),
        ))?;

        Ok(Self {
            broker,
            total_value_calculator,
            timer,
            trade_store,
            memory_store,
            chat_store,
            agent_factory,
            config,
            metrics,
        })
    }

    async fn process_order_results(
        stream: impl Stream<Item = Result<(Uuid, Result<OrderFulfillment, String>), BrokerError>>,
        broker: Arc<Broker>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        metrics: Arc<Metrics>,
    ) -> Result<(), ToolError> {
        pin_mut!(stream);

        while let Some((order_id, result)) = stream.next().await.transpose()? {
            if !trade_store.update_order_result(order_id, &result).await? {
                continue;
            }

            let (order, _) = trade_store
                .order_result(order_id)
                .await?
                .ok_or(ToolError::UnknownOrder(order_id))?;
            let contract = broker.get_contract(order.contract_id()).await?;
            let attributes = [
                KeyValue::new("symbol", contract.symbol().to_owned()),
                KeyValue::new("exchange", contract.exchange().to_owned()),
                KeyValue::new("side", order.side().to_string()),
            ];

            match &result {
                Ok(fulfillment) => {
                    metrics.orders_fulfilled.add(1, &attributes);
                    metrics
                        .order_quantity_fulfilled
                        .add(fulfillment.quantity().try_into()?, &attributes);

                    info!(
                        order_id = %order.id(),
                        price = %fulfillment.price(),
                        quantity = %fulfillment.quantity(),
                        commission = %fulfillment.commission(),
                        commission_currency = %fulfillment.commission_currency(),
                        "order fulfillment succeeded",
                    );
                }
                Err(error) => {
                    metrics.orders_cancelled.add(1, &attributes);
                    metrics
                        .order_quantity_cancelled
                        .add(order.quantity().try_into()?, &attributes);

                    warn!(
                        order_id = %order.id(),
                        %error,
                        "order fulfillment failed",
                    );
                }
            }
        }

        Ok(())
    }

    /// Executes a tool.
    pub async fn execute(&self, input: &ToolCall<ToolInput>) -> ToolCall<ToolOutput> {
        info!(
            tool = input.value().name(),
            id = input.id(),
            "executing tool",
        );

        let start_time = Instant::now();

        let output = match input.value() {
            ToolInput::ChatMessageListQuery(value) => {
                ToolOutput::ChatMessageListQuery(self.list_chat_messages(value).await)
            }
            ToolInput::ChatMessageSendCommand(value) => {
                ToolOutput::ChatMessageSendCommand(self.send_chat_message(value).await)
            }
            ToolInput::ContractNewsArticleQuery(value) => {
                ToolOutput::ContractNewsArticleQuery(self.contract_news_articles(value).await)
            }
            ToolInput::ContractNewsSubscriptionCommand(value) => {
                ToolOutput::ContractNewsSubscriptionCommand(
                    self.subscribe_contract_news(value).await,
                )
            }
            ToolInput::ContractSearchQuery(value) => {
                ToolOutput::ContractSearchQuery(self.contracts(value).await)
            }
            ToolInput::ContractResolutionQuery(value) => {
                ToolOutput::ContractResolutionQuery(self.contract(value).await)
            }
            ToolInput::MarketDataHistoryQuery(value) => {
                ToolOutput::MarketDataHistoryQuery(self.market_data_history(value).await)
            }
            ToolInput::MarketDataQuery(value) => {
                ToolOutput::MarketDataQuery(self.market_data(value).await)
            }
            ToolInput::MarketDataSubscriptionCommand(value) => {
                ToolOutput::MarketDataSubscriptionCommand(self.subscribe_market_data(value).await)
            }
            ToolInput::MarketDepthQuery(value) => {
                ToolOutput::MarketDepthQuery(self.market_depth(value).await)
            }
            ToolInput::MarketDepthSubscriptionCommand(value) => {
                ToolOutput::MarketDepthSubscriptionCommand(self.subscribe_market_depth(value).await)
            }
            ToolInput::MarketDepthUnsubscriptionCommand(value) => {
                ToolOutput::MarketDepthUnsubscriptionCommand(
                    self.unsubscribe_market_depth(value).await,
                )
            }
            ToolInput::MemoryCreationCommand(value) => {
                ToolOutput::MemoryCreationCommand(self.create_memory(value).await)
            }
            ToolInput::MemoryDeletionCommand(value) => {
                ToolOutput::MemoryDeletionCommand(self.delete_memory(value).await)
            }
            ToolInput::MemoryKeyListQuery => {
                ToolOutput::MemoryKeyListQuery(self.list_memory_keys().await)
            }
            ToolInput::MemoryRecallQuery(value) => {
                ToolOutput::MemoryRecallQuery(self.recall_memory(value).await)
            }
            ToolInput::NewsArticleQuery(value) => {
                ToolOutput::NewsArticleQuery(self.news_articles(value).await)
            }
            ToolInput::OrderAnalysisQuery(value) => {
                ToolOutput::OrderAnalysisQuery(self.analyze_order(value).await)
            }
            ToolInput::OrderCancellationCommand(value) => {
                ToolOutput::OrderCancellationCommand(self.cancel_order(value).await)
            }
            ToolInput::OrderResultListQuery(value) => {
                ToolOutput::OrderResultListQuery(self.order_results(value).await)
            }
            ToolInput::OrderResultQuery(value) => {
                ToolOutput::OrderResultQuery(self.order_result(value).await)
            }
            ToolInput::OrderSubmissionCommand(value) => {
                ToolOutput::OrderSubmissionCommand(self.submit_order(value).await)
            }
            ToolInput::PortfolioQuery => ToolOutput::PortfolioQuery(self.portfolio().await),
            ToolInput::SleepCommand(value) => ToolOutput::SleepCommand(self.sleep(value).await),
            ToolInput::SubAgentMessageCommand(value) => {
                ToolOutput::SubAgentMessageCommand(self.message_sub_agent(value).await)
            }
            ToolInput::SubAgentStartCommand(value) => {
                ToolOutput::SubAgentStartCommand(self.start_sub_agent(value).await)
            }
            ToolInput::SubAgentStopCommand(value) => {
                ToolOutput::SubAgentStopCommand(self.stop_sub_agent(value).await)
            }
            ToolInput::TotalValueQuery => ToolOutput::TotalValueQuery(self.total_values().await),
        };

        let attributes = [KeyValue::new("name", input.value().name())];

        self.metrics.tools.add(1, &attributes);

        if !matches!(input.value(), ToolInput::SleepCommand(_)) {
            self.metrics
                .tool_duration
                .record(start_time.elapsed().as_secs_f64() * 1000.0, &attributes);
        }

        if let Some(error) = output.error() {
            self.metrics.tools_failed.add(1, &attributes);
            error!(
                tool = input.value().name(),
                id = input.id(),
                %error,
                "tool failed",
            );
        } else {
            self.metrics.tools_succeeded.add(1, &attributes);
            info!(
                tool = input.value().name(),
                id = input.id(),
                "tool succeeded",
            );
        }

        ToolCall::new(input.id().into(), output)
    }

    async fn contracts(&self, input: &ContractSearchInput) -> Result<Vec<Contract>, ToolError> {
        info!(symbol = %input.symbol, currency = %input.currency, "querying contracts");

        Ok(self
            .broker
            .contracts(&input.symbol, input.currency, None)
            .await?)
    }

    async fn contract(&self, input: &ContractResolutionInput) -> Result<Box<Contract>, ToolError> {
        info!(contract_id = %input.contract_id, "resolving contract");

        Ok(self.broker.get_contract(input.contract_id).await?.into())
    }

    async fn subscribe_market_data(
        &self,
        input: &MarketDataSubscriptionInput,
    ) -> Result<(), ToolError> {
        info!(contract_id = %input.contract_id, "subscribing to market data");

        self.broker
            .subscribe_market_data(&[input.contract_id].into())
            .await?;

        Ok(())
    }

    async fn market_data_history(
        &self,
        input: &MarketDataHistoryInput,
    ) -> Result<Box<MarketDataHistory>, ToolError> {
        info!(
            contract_id = %input.contract_id,
            duration = input.duration.as_secs(),
            "querying market data history",
        );

        Ok(self
            .broker
            .market_data_history(
                input.contract_id,
                self.since(input.duration).await?,
                &input.price_tick_types.iter().copied().collect::<Vec<_>>(),
                &input.size_tick_types.iter().copied().collect::<Vec<_>>(),
            )
            .await?
            .into())
    }

    async fn market_data(&self, input: &MarketDataInput) -> Result<Box<MarketData>, ToolError> {
        info!(contract_id = %input.contract_id, "querying market data");

        Ok(self.broker.market_data(input.contract_id).await?.into())
    }

    async fn market_depth(&self, input: &MarketDepthInput) -> Result<Box<MarketDepth>, ToolError> {
        info!(contract_id = %input.contract_id, "querying market depth");

        Ok(self.broker.market_depth(input.contract_id).await?.into())
    }

    async fn subscribe_market_depth(
        &self,
        input: &MarketDepthSubscriptionInput,
    ) -> Result<(), ToolError> {
        info!(contract_id = %input.contract_id, "subscribing to market depth");

        self.broker
            .subscribe_market_depth(input.contract_id)
            .await?;

        Ok(())
    }

    async fn unsubscribe_market_depth(
        &self,
        input: &MarketDepthUnsubscriptionInput,
    ) -> Result<(), ToolError> {
        info!(contract_id = %input.contract_id, "unsubscribing from market depth");

        self.broker
            .unsubscribe_market_depth(input.contract_id)
            .await?;

        Ok(())
    }

    async fn analyze_order(
        &self,
        input: &OrderSubmissionInput,
    ) -> Result<Box<OrderAnalysis>, ToolError> {
        info!(
            contract_id = %input.order.contract_id(),
            side = %input.order.side(),
            type = %input.order.r#type(),
            quantity = %input.order.quantity(),
            "analyzing order",
        );

        self.validate_order(input).await?;

        Ok(self.broker.analyze_order(&input.order).await?.into())
    }

    async fn cancel_order(&self, input: &OrderCancellationInput) -> Result<(), ToolError> {
        info!(order_id = %input.order_id, "cancelling order");

        let (_, result) = self
            .trade_store
            .order_result(input.order_id)
            .await?
            .ok_or_else(|| ToolError::Execution(format!("order {} not found", input.order_id)))?;

        if result.is_some() {
            return Err(ToolError::Execution(format!(
                "order {} already completed",
                input.order_id,
            )));
        }

        self.broker.cancel_order(input.order_id).await?;

        Ok(())
    }

    async fn order_results(
        &self,
        input: &OrderResultListInput,
    ) -> Result<Vec<OrderResultOutput>, ToolError> {
        info!(
            duration = input.duration.as_secs(),
            "querying recent order results"
        );

        Ok(self
            .trade_store
            .order_results(self.since(input.duration).await?, self.timer.now().await)
            .await?
            .into_iter()
            .map(|(order, result)| OrderResultOutput {
                order,
                result: Some(result),
            })
            .collect())
    }

    async fn order_result(
        &self,
        input: &OrderResultInput,
    ) -> Result<Box<OrderResultOutput>, ToolError> {
        info!(order_id = %input.order_id, "querying order status");

        if let Some((order, result)) = self.trade_store.order_result(input.order_id).await? {
            Ok(OrderResultOutput { order, result }.into())
        } else {
            Err(ToolError::Execution(format!(
                "order {} not found",
                input.order_id
            )))
        }
    }

    async fn recall_memory(
        &self,
        input: &MemoryRecallInput,
    ) -> Result<Option<Box<Memory>>, ToolError> {
        info!(key = input.key, "recalling memory");

        Ok(self.memory_store.get(&input.key).await?.map(Box::new))
    }

    async fn news_articles(&self, input: &NewsArticleInput) -> Result<Vec<NewsArticle>, ToolError> {
        info!(
            duration = input.duration.as_secs(),
            "querying news headlines"
        );

        Ok(self
            .broker
            .news_articles(self.since(input.duration).await?)
            .await?)
    }

    async fn subscribe_contract_news(
        &self,
        input: &ContractNewsSubscriptionInput,
    ) -> Result<(), ToolError> {
        info!(contract_id = %input.contract_id, "subscribing to contract news");

        Ok(self
            .broker
            .subscribe_contract_news(input.contract_id)
            .await?)
    }

    async fn contract_news_articles(
        &self,
        input: &ContractNewsArticleInput,
    ) -> Result<Vec<NewsArticle>, ToolError> {
        info!(
            contract_id = %input.contract_id,
            duration = input.duration.as_secs(),
            "querying contract news headlines",
        );

        Ok(self
            .broker
            .contract_news_articles(input.contract_id, self.since(input.duration).await?)
            .await?)
    }

    async fn since(&self, duration: Duration) -> Result<DateTime<Utc>, ToolError> {
        self.timer
            .now()
            .await
            .checked_sub_signed(chrono::Duration::from_std(duration)?)
            .ok_or(ToolError::LookBackOverflow)
    }

    async fn list_memory_keys(&self) -> Result<Vec<String>, ToolError> {
        info!("listing memory keys");

        Ok(self.memory_store.keys().await?)
    }

    async fn create_memory(&self, input: &MemoryCreationInput) -> Result<(), ToolError> {
        info!(key = input.key, "creating memory");

        Ok(self.memory_store.create(&input.key, &input.value).await?)
    }

    async fn send_chat_message(
        &self,
        input: &ChatMessageSendInput,
    ) -> Result<Box<ChatMessage>, ToolError> {
        info!(
            group_id = %input.group_id,
            sender = input.sender,
            "sending chat message",
        );

        Ok(self
            .chat_store
            .send_message(input.group_id, &input.sender, &input.content)
            .await?
            .into())
    }

    async fn list_chat_messages(
        &self,
        input: &ChatMessageListInput,
    ) -> Result<Vec<ChatMessage>, ToolError> {
        info!(
            group_id = %input.group_id,
            limit = input.limit,
            "listing chat messages",
        );

        Ok(self
            .chat_store
            .messages(input.group_id, input.limit)
            .await?)
    }

    async fn delete_memory(&self, input: &MemoryDeletionInput) -> Result<(), ToolError> {
        info!(key = input.key, "deleting memory");

        Ok(self.memory_store.delete(&input.key).await?)
    }

    async fn submit_order(
        &self,
        input: &OrderSubmissionInput,
    ) -> Result<Box<OrderResultOutput>, ToolError> {
        info!(
            contract_id = %input.order.contract_id(),
            side = %input.order.side(),
            type = %input.order.r#type(),
            quantity = %input.order.quantity(),
            "submitting order",
        );

        self.validate_order(input).await?;

        let order = self
            .trade_store
            .create_order(&input.order, &input.rationale, self.broker.paper())
            .await?;

        let contract = self.broker.get_contract(order.contract_id()).await?;
        let attributes = [
            KeyValue::new("symbol", contract.symbol().to_owned()),
            KeyValue::new("exchange", contract.exchange().to_owned()),
            KeyValue::new("side", order.side().to_string()),
        ];
        let quantity = order.quantity().try_into()?;

        self.metrics.orders.add(1, &attributes);
        self.metrics.order_quantity.add(quantity, &attributes);

        if let Err(error) = self.broker.submit_order(&order).await {
            self.trade_store
                .update_order_result(order.id(), &Err(error.to_string()))
                .await?;

            self.metrics.orders_failed.add(1, &attributes);
            self.metrics
                .order_quantity_failed
                .add(quantity, &attributes);

            warn!(
                contract_id = %order.contract_id(),
                order_id = %order.id(),
                quantity = %order.quantity(),
                side = %order.side(),
                type = %order.r#type(),
                %error,
                "order submission failed",
            );

            return Err(error.into());
        }

        self.metrics.orders_submitted.add(1, &attributes);
        self.metrics
            .order_quantity_submitted
            .add(quantity, &attributes);

        info!(
            contract_id = %order.contract_id(),
            order_id = %order.id(),
            quantity = %order.quantity(),
            side = %order.side(),
            type = %order.r#type(),
            "order submission succeeded",
        );

        Ok(OrderResultOutput {
            order,
            result: None,
        }
        .into())
    }

    async fn portfolio(&self) -> Result<Box<Portfolio>, ToolError> {
        info!("querying portfolio");

        Ok(self.broker.portfolio().await?.into())
    }

    async fn sleep(&self, input: &SleepInput) -> Result<(), ToolError> {
        info!(duration = input.duration.as_secs(), "sleeping");

        self.timer.sleep(input.duration).await;

        Ok(())
    }

    async fn start_sub_agent(
        &self,
        input: &SubAgentStartInput,
    ) -> Result<SubAgentStartOutput, ToolError> {
        info!(prompt_length = input.prompt.len(), "starting sub-agent");

        Ok(SubAgentStartOutput {
            agent_id: self.agent_factory.start(input.prompt.clone()).await?,
        })
    }

    async fn stop_sub_agent(&self, input: &SubAgentStopInput) -> Result<(), ToolError> {
        let agent_id = parse_agent_id(&input.agent_id)?;

        info!(%agent_id, "stopping sub-agent");

        Ok(self.agent_factory.stop(agent_id).await?)
    }

    async fn message_sub_agent(&self, input: &SubAgentMessageInput) -> Result<(), ToolError> {
        let agent_id = parse_agent_id(&input.agent_id)?;

        info!(
            %agent_id,
            message_length = input.message.len(),
            "messaging sub-agent"
        );

        Ok(self.agent_factory.message(agent_id, &input.message).await?)
    }

    async fn total_values(&self) -> Result<BTreeMap<Currency, Decimal>, ToolError> {
        info!("querying total values");

        Ok(self
            .total_value_calculator
            .total_values(&self.broker.portfolio().await?)
            .await?)
    }

    async fn validate_order(&self, input: &OrderSubmissionInput) -> Result<(), ToolError> {
        if input.rationale.chars().count() < self.config.min_rationale_length() {
            return Err(ToolError::Execution(format!(
                "rationale too short ({} characters, minimum {})",
                input.rationale.chars().count(),
                self.config.min_rationale_length(),
            )));
        }

        let order = &input.order;

        if order.quantity() < Decimal::ZERO {
            return Err(ToolError::Execution(format!(
                "negative order quantity: {}",
                order.quantity()
            )));
        } else if !self.broker.is_subscribed(order.contract_id()).await {
            return Err(ToolError::Execution(format!(
                "contract {} not subscribed",
                order.contract_id()
            )));
        }

        let currency = self
            .broker
            .get_contract(order.contract_id())
            .await?
            .currency();

        if !self.config.currencies().contains(&currency) {
            return Err(ToolError::Execution(format!(
                "currency {currency} disallowed"
            )));
        } else if order.side() == OrderSide::Sell {
            return Self::validate_sell_quantity(&self.broker.portfolio().await?, order);
        }

        // TODO Cache these computation.
        let (portfolio, market_data) = try_join!(
            self.broker.portfolio(),
            try_join_all(
                self.broker
                    .subscribed_contracts()
                    .await?
                    .iter()
                    .filter(|contract| contract.currency() == currency)
                    .map(|contract| self.broker.market_data(contract.id())),
            ),
        )?;

        let market_data = market_data
            .into_iter()
            .filter_map(|data| Some((data.contract_id(), data.last().or(data.close())?)))
            .collect::<HashMap<_, _>>();

        let position_currencies = self
            .broker
            .list_contracts(&portfolio.positions().keys().copied().collect::<Vec<_>>())
            .await?
            .into_iter()
            .map(|contract| (contract.id(), contract.currency()))
            .collect::<HashMap<_, _>>();

        let cash = portfolio
            .cash()
            .get(&currency)
            .copied()
            .unwrap_or(Decimal::ZERO);
        let total_value = cash
            + portfolio
                .positions()
                .iter()
                .filter(|(contract_id, _)| position_currencies.get(contract_id) == Some(&currency))
                .map(|(&contract_id, position)| {
                    Self::position_value(contract_id, position, &market_data)
                })
                .sum::<Decimal>();

        if total_value <= Decimal::ZERO {
            return Err(ToolError::Execution("unhealthy portfolio state".into()));
        }

        let order_value = order.quantity() * Self::reference_price(order, &market_data)?;

        self.validate_position_ratio(&portfolio, &market_data, order, order_value, total_value)?;
        self.validate_cash_ratio(cash, order_value, total_value)?;

        Ok(())
    }

    fn validate_sell_quantity(portfolio: &Portfolio, order: &OrderValue) -> Result<(), ToolError> {
        let position_quantity = portfolio
            .position(order.contract_id())
            .map(Position::quantity)
            .unwrap_or(Decimal::ZERO);

        if order.quantity() > position_quantity {
            return Err(ToolError::Execution(format!(
                "sell quantity exceeding position: {} > {position_quantity}",
                order.quantity(),
            )));
        }

        Ok(())
    }

    fn validate_position_ratio(
        &self,
        portfolio: &Portfolio,
        market_data: &HashMap<ContractId, Decimal>,
        order: &OrderValue,
        order_value: Decimal,
        total_value: Decimal,
    ) -> Result<(), ToolError> {
        let ratio = (portfolio
            .position(order.contract_id())
            .map(|position| Self::position_value(order.contract_id(), position, market_data))
            .unwrap_or_default()
            + order_value)
            / total_value;

        if ratio > self.config.max_position_ratio() {
            return Err(ToolError::Execution(format!(
                "position size exceeded: {ratio} > {}",
                self.config.max_position_ratio(),
            )));
        }

        Ok(())
    }

    fn validate_cash_ratio(
        &self,
        cash: Decimal,
        order_value: Decimal,
        total_value: Decimal,
    ) -> Result<(), ToolError> {
        let ratio = (cash - order_value) / total_value;

        if ratio < self.config.min_cash_reserve_ratio() {
            return Err(ToolError::Execution(format!(
                "insufficient cash reserve: {ratio} < {}",
                self.config.min_cash_reserve_ratio(),
            )));
        }

        Ok(())
    }

    fn position_value(
        contract_id: ContractId,
        position: &Position,
        market_data: &HashMap<ContractId, Decimal>,
    ) -> Decimal {
        position.current_value(market_data.get(&contract_id).copied())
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
}

fn parse_agent_id(value: &str) -> Result<Uuid, ToolError> {
    Uuid::parse_str(value)
        .map_err(|error| ToolError::Execution(format!("invalid sub-agent ID {value}: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BrokerKind, ContractStore, ContractValue, Currency, ExternalOrder, ExternalOrderStore,
        PriceTickStore, Tick, TickType, TimeInForce, TursoChatStore, TursoContractStore,
        TursoExternalOrderStore, TursoMemoryStore, TursoNewsStore, TursoPriceTickStore,
        TursoSizeTickStore, TursoTradeStore,
        ai_client::{AiClientError, AiResponse},
        ai_client_factory::StubAiClientFactory,
        broker_client::StubBrokerClient,
        job::{PermanentJobProcessor, TransientJobProcessor},
        store::turso::create_test_database,
        timer::StubTimer,
        tool::{MemoryCreationInput, MemoryDeletionInput, MemoryRecallInput, OrderResultListInput},
    };
    use alloc::collections::{BTreeMap, BTreeSet};
    use chrono::{DateTime, Utc};
    use core::time::Duration;
    use rust_decimal::Decimal;
    use turso::Database;

    fn sample_contract() -> Contract {
        Contract::restore(
            ContractId::new(1),
            "AAPL".into(),
            Currency::Usd,
            "SMART".into(),
        )
    }

    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_positions() -> BTreeMap<ContractValue, Position> {
        [(
            ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    fn sample_price_ticks(time: DateTime<Utc>) -> Vec<Tick<Decimal>> {
        vec![Tick::new(TickType::Close, Decimal::new(15100, 2), time)]
    }

    async fn populate_sample_price_ticks(store: &TursoPriceTickStore) {
        store
            .create(sample_contract().id(), &sample_price_ticks(Utc::now()))
            .await
            .unwrap();
    }

    async fn create_database_with_contracts(contracts: &[(&str, Currency)]) -> Database {
        let database = create_test_database().await;
        let store = TursoContractStore::new(database.clone());

        for (symbol, currency) in contracts {
            store
                .create(&ContractValue::new(
                    (*symbol).into(),
                    *currency,
                    "SMART".into(),
                ))
                .await
                .unwrap();
        }

        database
    }

    async fn create_executor(
        times: Vec<DateTime<Utc>>,
    ) -> (
        Arc<ToolExecutor>,
        Arc<TursoTradeStore>,
        Arc<TursoExternalOrderStore>,
    ) {
        create_executor_with_client(
            times,
            StubBrokerClient::new(sample_cash(), sample_positions(), vec![]),
            &opentelemetry::global::meter("hathaway"),
        )
        .await
    }

    async fn create_executor_with_client(
        times: Vec<DateTime<Utc>>,
        client: StubBrokerClient,
        meter: &Meter,
    ) -> (
        Arc<ToolExecutor>,
        Arc<TursoTradeStore>,
        Arc<TursoExternalOrderStore>,
    ) {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(times));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));

        let broker = Arc::new(
            Broker::try_new(
                Arc::new(client),
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                external_order_store.clone(),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );

        broker
            .subscribe_market_data(&[sample_contract().id()].into())
            .await
            .unwrap();

        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

        let agent_factory =
            crate::AgentFactory::new(Arc::new(StubAiClientFactory::new(vec![])), 8, meter.clone());

        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store.clone(),
                memory_store.clone(),
                chat_store,
                agent_factory,
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                meter,
            )
            .await
            .unwrap(),
        );

        populate_sample_price_ticks(&price_tick_store).await;

        (executor, trade_store, external_order_store)
    }

    async fn wait_for_order_result(
        store: &TursoTradeStore,
        order_id: uuid::Uuid,
    ) -> Result<OrderFulfillment, String> {
        for _ in 0..100 {
            if let Some((_, Some(result))) = store.order_result(order_id).await.unwrap() {
                return result;
            }

            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        panic!("timed out waiting for order result");
    }

    #[tokio::test]
    async fn execute_portfolio_query() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new("call-1".into(), ToolInput::PortfolioQuery);

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-1");

        let ToolOutput::PortfolioQuery(Ok(portfolio)) = output.value() else {
            panic!("expected portfolio");
        };
        assert!(portfolio.cash().contains_key(&Currency::Usd));
    }

    #[tokio::test]
    async fn execute_contract_search_query() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-contract".into(),
            ToolInput::ContractSearchQuery(ContractSearchInput {
                symbol: "AAPL".into(),
                currency: Currency::Usd,
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::ContractSearchQuery(Ok(contracts)) = output.value() else {
            panic!("expected contracts");
        };
        assert_eq!(contracts.len(), 1);
        assert_eq!(contracts[0].id(), ContractId::new(1));
        assert_eq!(contracts[0].symbol(), "AAPL");
        assert_eq!(contracts[0].currency(), Currency::Usd);
    }

    #[tokio::test]
    async fn execute_contract_search_query_for_unknown_symbol() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-contract-new".into(),
            ToolInput::ContractSearchQuery(ContractSearchInput {
                symbol: "MSFT".into(),
                currency: Currency::Usd,
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::ContractSearchQuery(Ok(contracts)) = output.value() else {
            panic!("expected contracts");
        };
        assert_eq!(contracts.len(), 1);
        assert_eq!(contracts[0].symbol(), "MSFT");
        assert_eq!(contracts[0].currency(), Currency::Usd);
    }

    #[tokio::test]
    async fn execute_contract_resolution_query() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-resolve".into(),
            ToolInput::ContractResolutionQuery(ContractResolutionInput {
                contract_id: sample_contract().id(),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-resolve");

        let ToolOutput::ContractResolutionQuery(Ok(contract)) = output.value() else {
            panic!("expected contract");
        };
        assert_eq!(contract.id(), sample_contract().id());
        assert_eq!(contract.symbol(), "AAPL");
        assert_eq!(contract.currency(), Currency::Usd);
    }

    #[tokio::test]
    async fn execute_contract_resolution_query_for_unknown_id() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-resolve-unknown".into(),
            ToolInput::ContractResolutionQuery(ContractResolutionInput {
                contract_id: ContractId::new(999),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::ContractResolutionQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("not found"));
    }

    #[tokio::test]
    async fn execute_total_value_query() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new("call-total".into(), ToolInput::TotalValueQuery);

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-total");

        let ToolOutput::TotalValueQuery(Ok(values)) = output.value() else {
            panic!("expected total values");
        };
        assert_eq!(
            values,
            &[(
                Currency::Usd,
                Decimal::new(100_000_00, 2) + Decimal::new(15100, 2) * Decimal::new(10, 0),
            )]
            .into(),
        );
    }

    #[tokio::test]
    async fn execute_market_data_query() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-2".into(),
            ToolInput::MarketDataQuery(MarketDataInput {
                contract_id: ContractId::new(1),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-2");

        let ToolOutput::MarketDataQuery(Ok(data)) = output.value() else {
            panic!("expected market data");
        };
        assert_eq!(data.contract_id(), ContractId::new(1));
    }

    #[tokio::test]
    async fn execute_market_depth_query() {
        let (executor, _, _) = create_executor(vec![]).await;

        executor
            .execute(&ToolCall::new(
                "call-depth-subscribe".into(),
                ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                    contract_id: sample_contract().id(),
                }),
            ))
            .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth".into(),
                ToolInput::MarketDepthQuery(MarketDepthInput {
                    contract_id: sample_contract().id(),
                }),
            ))
            .await;

        assert_eq!(output.id(), "call-depth");

        let ToolOutput::MarketDepthQuery(Ok(depth)) = output.value() else {
            panic!("expected market depth");
        };
        assert!(depth.bids().is_empty());
        assert!(depth.asks().is_empty());
    }

    #[tokio::test]
    async fn fail_market_depth_query_for_unsubscribed_contract() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-depth-missing".into(),
            ToolInput::MarketDepthQuery(MarketDepthInput {
                contract_id: ContractId::new(999),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::MarketDepthQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::Broker(_)));
    }

    #[tokio::test]
    async fn fail_market_depth_query_for_market_data_only_subscription() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-depth-no-depth".into(),
            ToolInput::MarketDepthQuery(MarketDepthInput {
                contract_id: sample_contract().id(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::MarketDepthQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::Broker(_)));
    }

    #[tokio::test]
    async fn execute_market_depth_subscription_command() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-depth-subscribe".into(),
            ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                contract_id: sample_contract().id(),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(
            *output.value(),
            ToolOutput::MarketDepthSubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn execute_market_depth_unsubscription_command() {
        let (executor, _, _) = create_executor(vec![]).await;

        executor
            .execute(&ToolCall::new(
                "call-depth-subscribe".into(),
                ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                    contract_id: sample_contract().id(),
                }),
            ))
            .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth-unsubscribe".into(),
                ToolInput::MarketDepthUnsubscriptionCommand(
                    crate::tool::MarketDepthUnsubscriptionInput {
                        contract_id: sample_contract().id(),
                    },
                ),
            ))
            .await;

        assert_eq!(
            *output.value(),
            ToolOutput::MarketDepthUnsubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn fail_market_depth_unsubscription_for_unknown_contract() {
        let (executor, _, _) = create_executor(vec![]).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth-unsubscribe-missing".into(),
                ToolInput::MarketDepthUnsubscriptionCommand(
                    crate::tool::MarketDepthUnsubscriptionInput {
                        contract_id: ContractId::new(999),
                    },
                ),
            ))
            .await;

        let ToolOutput::MarketDepthUnsubscriptionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::Broker(_)));
    }

    #[tokio::test]
    async fn fail_market_depth_query_after_unsubscription() {
        let (executor, _, _) = create_executor(vec![]).await;

        executor
            .execute(&ToolCall::new(
                "call-depth-subscribe".into(),
                ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                    contract_id: sample_contract().id(),
                }),
            ))
            .await;
        executor
            .execute(&ToolCall::new(
                "call-depth-unsubscribe".into(),
                ToolInput::MarketDepthUnsubscriptionCommand(
                    crate::tool::MarketDepthUnsubscriptionInput {
                        contract_id: sample_contract().id(),
                    },
                ),
            ))
            .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth-after-unsubscribe".into(),
                ToolInput::MarketDepthQuery(MarketDepthInput {
                    contract_id: sample_contract().id(),
                }),
            ))
            .await;

        let ToolOutput::MarketDepthQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::Broker(_)));
    }

    #[tokio::test]
    async fn execute_market_data_history_query() {
        let (executor, _, _) = create_executor(vec![Utc::now()]).await;
        let input = ToolCall::new(
            "call-history".into(),
            ToolInput::MarketDataHistoryQuery(crate::tool::MarketDataHistoryInput {
                contract_id: ContractId::new(1),
                duration: Duration::from_secs(3_600),
                price_tick_types: [crate::TickType::Close].into(),
                size_tick_types: BTreeSet::new(),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-history");

        let ToolOutput::MarketDataHistoryQuery(Ok(history)) = output.value() else {
            panic!("expected market data history");
        };
        assert_eq!(history.contract_id(), ContractId::new(1));
    }

    #[tokio::test]
    async fn reject_market_data_history_query_duration_overflow() {
        let (executor, _, _) = create_executor(vec![Utc::now()]).await;
        let input = ToolCall::new(
            "call-history-overflow".into(),
            ToolInput::MarketDataHistoryQuery(crate::tool::MarketDataHistoryInput {
                contract_id: ContractId::new(1),
                duration: Duration::MAX,
                price_tick_types: [crate::TickType::Close].into(),
                size_tick_types: BTreeSet::new(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::MarketDataHistoryQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::OutOfRange(_)));
    }

    #[tokio::test]
    async fn execute_order_result_query_not_found() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-4".into(),
            ToolInput::OrderResultQuery(OrderResultInput {
                order_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7".parse().unwrap(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::OrderResultQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("not found"));
    }

    #[tokio::test]
    async fn execute_order_result_list_query_when_empty() {
        let (executor, _, _) = create_executor(vec![Utc::now()]).await;
        let input = ToolCall::new(
            "call-list-empty".into(),
            ToolInput::OrderResultListQuery(OrderResultListInput {
                duration: Duration::from_secs(3_600),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::OrderResultListQuery(Ok(results)) = output.value() else {
            panic!("expected order result list");
        };
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn skip_pending_order_in_result_list() {
        let (executor, _, _) = create_executor(vec![Utc::now(); 3]).await;

        executor
            .execute(&ToolCall::new(
                "call-submit-list".into(),
                ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                    order: OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(150_00, 2),
                        },
                        Decimal::new(1, 0),
                        TimeInForce::FillOrKill,
                    ),
                    rationale: "A sufficiently long rationale that satisfies the minimum length \
                                enforced by the tool executor configuration."
                        .into(),
                }),
            ))
            .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-list".into(),
                ToolInput::OrderResultListQuery(OrderResultListInput {
                    duration: Duration::from_secs(3_600),
                }),
            ))
            .await;

        let ToolOutput::OrderResultListQuery(Ok(results)) = output.value() else {
            panic!("expected order result list");
        };
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn reject_order_result_list_duration_overflow() {
        let (executor, _, _) = create_executor(vec![Utc::now()]).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-list-overflow".into(),
                ToolInput::OrderResultListQuery(OrderResultListInput {
                    duration: Duration::MAX,
                }),
            ))
            .await;

        let ToolOutput::OrderResultListQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::OutOfRange(_)));
    }

    fn submit_limit_order_input() -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-submit".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        )
    }

    fn analyze_limit_order_input() -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-analyze".into(),
            ToolInput::OrderAnalysisQuery(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        )
    }

    #[tokio::test]
    async fn execute_order_submission_command() {
        let (executor, _, external_order_store) = create_executor(vec![Utc::now(); 2]).await;

        let output = executor.execute(&submit_limit_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected submit order success");
        };
        assert_eq!(status.result, None);

        assert_eq!(
            external_order_store.get(status.order.id()).await.unwrap(),
            Some(ExternalOrder::new(
                "stub-1".into(),
                BrokerKind::Stub,
                serde_json::Value::Null,
            )),
        );
    }

    #[tokio::test]
    async fn persist_order_result_from_broker_stream() {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(vec![Utc::now(); 3]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));

        let order = trade_store
            .create_order(
                &OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Market,
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                "registering an order to test the broker order result stream consumer",
                false,
            )
            .await
            .unwrap();
        external_order_store
            .create(
                order.id(),
                &ExternalOrder::new("ext-stream".into(), BrokerKind::Stub, Default::default()),
            )
            .await
            .unwrap();

        let fulfillment = OrderFulfillment::new(
            Decimal::new(150_25, 2),
            Decimal::new(1, 0),
            Decimal::new(1_25, 2),
            Currency::Usd,
        );
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(
                    StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                        .enqueue_order_result(Ok(("ext-stream".into(), Ok(fulfillment.clone())))),
                ),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                external_order_store,
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );

        let _executor = ToolExecutor::try_new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            trade_store.clone(),
            memory_store.clone(),
            chat_store,
            crate::AgentFactory::new(
                Arc::new(StubAiClientFactory::new(vec![])),
                8,
                opentelemetry::global::meter("hathaway"),
            ),
            Arc::new(PermanentJobProcessor::new()),
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
                Decimal::new(5, 2),
                Decimal::new(5, 2),
            ),
            &opentelemetry::global::meter("hathaway"),
        )
        .await
        .unwrap();

        assert_eq!(
            wait_for_order_result(&trade_store, order.id()).await,
            Ok(fulfillment),
        );
    }

    #[tokio::test]
    async fn persist_order_failure_from_broker_stream() {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(vec![Utc::now(); 3]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let external_order_store = Arc::new(TursoExternalOrderStore::new(
            database.clone(),
            timer.clone(),
        ));

        let order = trade_store
            .create_order(
                &OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Market,
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                "registering an order to test the failure path of the broker order result stream",
                false,
            )
            .await
            .unwrap();
        external_order_store
            .create(
                order.id(),
                &ExternalOrder::new("ext-failure".into(), BrokerKind::Stub, Default::default()),
            )
            .await
            .unwrap();

        let broker = Arc::new(
            Broker::try_new(
                Arc::new(
                    StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                        .enqueue_order_result(Ok(("ext-failure".into(), Err("cancelled".into())))),
                ),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                external_order_store,
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );

        let _executor = ToolExecutor::try_new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            trade_store.clone(),
            memory_store.clone(),
            chat_store,
            crate::AgentFactory::new(
                Arc::new(StubAiClientFactory::new(vec![])),
                8,
                opentelemetry::global::meter("hathaway"),
            ),
            Arc::new(PermanentJobProcessor::new()),
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
                Decimal::new(5, 2),
                Decimal::new(5, 2),
            ),
            &opentelemetry::global::meter("hathaway"),
        )
        .await
        .unwrap();

        assert_eq!(
            wait_for_order_result(&trade_store, order.id()).await,
            Err("cancelled".into()),
        );
    }

    #[tokio::test]
    async fn update_order_result_on_submission_failure() {
        let from = Utc::now();
        let (executor, store, _) = create_executor_with_client(
            vec![from; 3],
            StubBrokerClient::new(sample_cash(), sample_positions(), vec![]).enqueue_submission(
                Err(crate::broker_client::BrokerClientError::new("rejected")),
            ),
            &opentelemetry::global::meter("hathaway"),
        )
        .await;

        let output = executor.execute(&submit_limit_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected submission failure");
        };
        assert!(error.to_string().contains("rejected"));

        let results = store
            .order_results(from - chrono::Duration::seconds(1), Utc::now())
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert!(
            results[0]
                .1
                .as_ref()
                .expect_err("expected failure result")
                .contains("rejected"),
        );
    }

    #[tokio::test]
    async fn reject_order_submission_command_with_short_rationale() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-short".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "Too short".into(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("rationale too short"));
    }

    #[tokio::test]
    async fn reject_order_for_empty_portfolio() {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));

        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(
                    Default::default(),
                    Default::default(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );

        broker
            .subscribe_market_data(&[sample_contract().id()].into())
            .await
            .unwrap();

        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store,
                memory_store.clone(),
                chat_store,
                crate::AgentFactory::new(
                    Arc::new(StubAiClientFactory::new(vec![])),
                    8,
                    opentelemetry::global::meter("hathaway"),
                ),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        populate_sample_price_ticks(&price_tick_store).await;

        let input = ToolCall::new(
            "call-empty".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("unhealthy portfolio state"));
    }

    fn jpy_contract() -> Contract {
        Contract::restore(
            ContractId::new(2),
            "AAPL".into(),
            Currency::Jpy,
            "SMART".into(),
        )
    }

    async fn create_multi_currency_executor(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
        max_position_ratio: Decimal,
        min_cash_reserve_ratio: Decimal,
        times: Vec<DateTime<Utc>>,
    ) -> Arc<ToolExecutor> {
        let database =
            create_database_with_contracts(&[("AAPL", Currency::Usd), ("AAPL", Currency::Jpy)])
                .await;
        let timer = Arc::new(StubTimer::new(times));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));

        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(cash, positions, vec![])),
                Arc::new(TursoContractStore::new(database.clone())),
                price_tick_store.clone(),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );

        broker
            .subscribe_market_data(&[sample_contract().id(), jpy_contract().id()].into())
            .await
            .unwrap();

        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store,
                memory_store.clone(),
                chat_store,
                crate::AgentFactory::new(
                    Arc::new(StubAiClientFactory::new(vec![])),
                    8,
                    opentelemetry::global::meter("hathaway"),
                ),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Jpy, Currency::Usd].into(),
                    50,
                    max_position_ratio,
                    min_cash_reserve_ratio,
                ),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        for contract_id in [sample_contract().id(), jpy_contract().id()] {
            price_tick_store
                .create(contract_id, &sample_price_ticks(Utc::now()))
                .await
                .unwrap();
        }

        executor
    }

    fn jpy_order_input() -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-jpy".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    jpy_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(100_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        )
    }

    #[tokio::test]
    async fn validate_order_against_its_own_currency_cash() {
        let executor = create_multi_currency_executor(
            [
                (Currency::Usd, Decimal::new(1_000_000_00, 2)),
                (Currency::Jpy, Decimal::new(10_000_00, 2)),
            ]
            .into(),
            Default::default(),
            Decimal::new(50, 2),
            Decimal::new(50, 2),
            vec![Utc::now(); 2],
        )
        .await;

        let output = executor.execute(&jpy_order_input()).await;

        assert!(matches!(
            output.value(),
            ToolOutput::OrderSubmissionCommand(Ok(_))
        ));
    }

    #[tokio::test]
    async fn skip_foreign_currency_positions_in_total_value() {
        let executor = create_multi_currency_executor(
            [
                (Currency::Usd, Decimal::new(0, 0)),
                (Currency::Jpy, Decimal::new(10_000_00, 2)),
            ]
            .into(),
            [(
                ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
                Position::new(Decimal::new(100, 0), Decimal::new(100_00, 2)),
            )]
            .into(),
            Decimal::new(60, 2),
            Decimal::new(60, 2),
            vec![Utc::now(); 2],
        )
        .await;

        let output = executor.execute(&jpy_order_input()).await;

        assert!(matches!(
            output.value(),
            ToolOutput::OrderSubmissionCommand(Ok(_))
        ));
    }

    #[tokio::test]
    async fn reject_order_when_its_own_currency_cash_is_insufficient() {
        let executor = create_multi_currency_executor(
            [
                (Currency::Usd, Decimal::new(1_000_000_00, 2)),
                (Currency::Jpy, Decimal::new(200_00, 2)),
            ]
            .into(),
            Default::default(),
            Decimal::new(60, 2),
            Decimal::new(60, 2),
            vec![],
        )
        .await;

        let output = executor.execute(&jpy_order_input()).await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("insufficient cash reserve"));
    }

    #[tokio::test]
    async fn reject_order_for_disallowed_currency() {
        let database =
            create_database_with_contracts(&[("AAPL", Currency::Usd), ("AAPL", Currency::Jpy)])
                .await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );

        broker
            .subscribe_market_data(&[jpy_contract().id()].into())
            .await
            .unwrap();

        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store,
                memory_store.clone(),
                chat_store,
                crate::AgentFactory::new(
                    Arc::new(StubAiClientFactory::new(vec![])),
                    8,
                    opentelemetry::global::meter("hathaway"),
                ),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        let output = executor
            .execute(&ToolCall::new(
                "call-disallowed".into(),
                ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                    order: OrderValue::new(
                        jpy_contract().id(),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(100_00, 2),
                        },
                        Decimal::new(1, 0),
                        TimeInForce::FillOrKill,
                    ),
                    rationale: "A sufficiently long rationale that satisfies the minimum \
                                length enforced by the tool executor configuration."
                        .into(),
                }),
            ))
            .await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("disallowed"));
    }

    #[tokio::test]
    async fn reject_order_with_negative_quantity() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-negative-quantity".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(-1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        );

        let output = executor.execute(&input).await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("negative order quantity"));
    }

    #[tokio::test]
    async fn reject_order_for_unsubscribed_contract() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-unsubscribed".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    ContractId::new(999),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        );

        let output = executor.execute(&input).await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("not subscribed"));
    }

    fn sell_order_input(quantity: Decimal) -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-sell".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Sell,
                    OrderType::Market,
                    quantity,
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        )
    }

    #[tokio::test]
    async fn execute_sell_order_within_position() {
        let (executor, _, _) = create_executor(vec![Utc::now(); 2]).await;

        let output = executor
            .execute(&sell_order_input(Decimal::new(1, 0)))
            .await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected sell success");
        };
        assert_eq!(status.order.side(), OrderSide::Sell);
    }

    #[tokio::test]
    async fn execute_sell_order_for_full_position() {
        let (executor, _, _) = create_executor(vec![Utc::now(); 2]).await;

        let output = executor
            .execute(&sell_order_input(Decimal::new(10, 0)))
            .await;

        assert!(matches!(
            output.value(),
            ToolOutput::OrderSubmissionCommand(Ok(_)),
        ));
    }

    #[tokio::test]
    async fn reject_sell_order_exceeding_position() {
        let (executor, _, _) = create_executor(vec![]).await;

        let output = executor
            .execute(&sell_order_input(Decimal::new(11, 0)))
            .await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(
            error
                .to_string()
                .contains("sell quantity exceeding position")
        );
    }

    #[tokio::test]
    async fn reject_sell_order_without_position() {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(
                    sample_cash(),
                    Default::default(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );

        broker
            .subscribe_market_data(&[sample_contract().id()].into())
            .await
            .unwrap();

        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store,
                memory_store.clone(),
                chat_store,
                crate::AgentFactory::new(
                    Arc::new(StubAiClientFactory::new(vec![])),
                    8,
                    opentelemetry::global::meter("hathaway"),
                ),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        let output = executor
            .execute(&sell_order_input(Decimal::new(1, 0)))
            .await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(
            error
                .to_string()
                .contains("sell quantity exceeding position")
        );
    }

    fn cancel_order_input(order_id: uuid::Uuid) -> ToolCall<ToolInput> {
        ToolCall::new(
            format!("call-cancel-{order_id}"),
            ToolInput::OrderCancellationCommand(OrderCancellationInput { order_id }),
        )
    }

    #[tokio::test]
    async fn execute_order_cancellation_command() {
        let (executor, _, _) = create_executor(vec![Utc::now(); 2]).await;

        let ToolOutput::OrderSubmissionCommand(Ok(submission)) = executor
            .execute(&submit_limit_order_input())
            .await
            .value()
            .clone()
        else {
            panic!("expected submit success");
        };

        let output = executor
            .execute(&cancel_order_input(submission.order.id()))
            .await;

        assert_eq!(
            *output.value(),
            ToolOutput::OrderCancellationCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn reject_order_cancellation_for_unknown_order() {
        let (executor, _, _) = create_executor(vec![]).await;

        let output = executor
            .execute(&cancel_order_input(
                "7c9e6679-7425-40de-944b-e07fc1f90ae7".parse().unwrap(),
            ))
            .await;

        let ToolOutput::OrderCancellationCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("not found"));
    }

    #[tokio::test]
    async fn reject_order_cancellation_for_completed_order() {
        let (executor, store, _) = create_executor(vec![Utc::now(); 3]).await;

        let ToolOutput::OrderSubmissionCommand(Ok(submission)) = executor
            .execute(&submit_limit_order_input())
            .await
            .value()
            .clone()
        else {
            panic!("expected submit success");
        };
        store
            .update_order_result(submission.order.id(), &Err("already done".into()))
            .await
            .unwrap();

        let output = executor
            .execute(&cancel_order_input(submission.order.id()))
            .await;

        let ToolOutput::OrderCancellationCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("already completed"));
    }

    #[tokio::test]
    async fn execute_market_data_subscription_command() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-subscribe".into(),
            ToolInput::MarketDataSubscriptionCommand(MarketDataSubscriptionInput {
                contract_id: sample_contract().id(),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(
            *output.value(),
            ToolOutput::MarketDataSubscriptionCommand(Ok(()))
        );
    }

    #[tokio::test]
    async fn execute_news_article_query() {
        let client = StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
            .enqueue_news_articles(vec![NewsArticle::new(
                "BZ".into(),
                "Hello".into(),
                "Body".into(),
                Utc::now(),
            )]);
        let (executor, _, _) =
            create_executor_with_client(vec![], client, &opentelemetry::global::meter("hathaway"))
                .await;

        for _ in 0..8 {
            tokio::task::yield_now().await;
            let output = executor
                .execute(&ToolCall::new(
                    "call-news-articles".into(),
                    ToolInput::NewsArticleQuery(crate::tool::NewsArticleInput {
                        duration: Duration::from_secs(3_600),
                    }),
                ))
                .await;
            let ToolOutput::NewsArticleQuery(Ok(articles)) = output.value() else {
                panic!("expected news headlines");
            };
            if !articles.is_empty() {
                assert_eq!(articles[0].headline(), "Hello");
                return;
            }
        }

        panic!("expected to receive a news headline");
    }

    #[tokio::test]
    async fn reject_news_article_query_duration_overflow() {
        let (executor, _, _) = create_executor(vec![Utc::now()]).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-news-articles-overflow".into(),
                ToolInput::NewsArticleQuery(crate::tool::NewsArticleInput {
                    duration: Duration::MAX,
                }),
            ))
            .await;

        let ToolOutput::NewsArticleQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::OutOfRange(_)));
    }

    #[tokio::test]
    async fn execute_contract_news_subscription_command() {
        let (executor, _, _) = create_executor_with_client(
            vec![],
            StubBrokerClient::new(sample_cash(), sample_positions(), vec![]),
            &opentelemetry::global::meter("hathaway"),
        )
        .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-subscribe".into(),
                ToolInput::ContractNewsSubscriptionCommand(
                    crate::tool::ContractNewsSubscriptionInput {
                        contract_id: sample_contract().id(),
                    },
                ),
            ))
            .await;

        assert_eq!(
            *output.value(),
            ToolOutput::ContractNewsSubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn execute_contract_news_article_query() {
        let client = StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
            .enqueue_contract_news_articles(vec![NewsArticle::new(
                "BZ".into(),
                "Hello".into(),
                "Body".into(),
                Utc::now(),
            )]);
        let (executor, _, _) =
            create_executor_with_client(vec![], client, &opentelemetry::global::meter("hathaway"))
                .await;

        executor
            .execute(&ToolCall::new(
                "call-contract-news-subscribe".into(),
                ToolInput::ContractNewsSubscriptionCommand(
                    crate::tool::ContractNewsSubscriptionInput {
                        contract_id: sample_contract().id(),
                    },
                ),
            ))
            .await;

        for _ in 0..8 {
            tokio::task::yield_now().await;
            let output = executor
                .execute(&ToolCall::new(
                    "call-contract-news-articles".into(),
                    ToolInput::ContractNewsArticleQuery(crate::tool::ContractNewsArticleInput {
                        contract_id: sample_contract().id(),
                        duration: Duration::from_secs(3_600),
                    }),
                ))
                .await;
            let ToolOutput::ContractNewsArticleQuery(Ok(articles)) = output.value() else {
                panic!("expected contract news headlines");
            };
            if !articles.is_empty() {
                assert_eq!(articles[0].headline(), "Hello");
                return;
            }
        }

        panic!("expected to receive a contract news headline");
    }

    #[tokio::test]
    async fn reject_contract_news_article_query_duration_overflow() {
        let (executor, _, _) = create_executor(vec![Utc::now()]).await;

        executor
            .execute(&ToolCall::new(
                "call-contract-news-subscribe".into(),
                ToolInput::ContractNewsSubscriptionCommand(
                    crate::tool::ContractNewsSubscriptionInput {
                        contract_id: sample_contract().id(),
                    },
                ),
            ))
            .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-articles-overflow".into(),
                ToolInput::ContractNewsArticleQuery(crate::tool::ContractNewsArticleInput {
                    contract_id: sample_contract().id(),
                    duration: Duration::MAX,
                }),
            ))
            .await;

        let ToolOutput::ContractNewsArticleQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::OutOfRange(_)));
    }

    #[tokio::test]
    async fn fail_contract_news_article_query_before_subscription() {
        let (executor, _, _) = create_executor_with_client(
            vec![],
            StubBrokerClient::new(sample_cash(), sample_positions(), vec![]),
            &opentelemetry::global::meter("hathaway"),
        )
        .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-articles".into(),
                ToolInput::ContractNewsArticleQuery(crate::tool::ContractNewsArticleInput {
                    contract_id: sample_contract().id(),
                    duration: Duration::from_secs(3_600),
                }),
            ))
            .await;

        let ToolOutput::ContractNewsArticleQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::Broker(_)));
    }

    #[tokio::test]
    async fn execute_sleep_command() {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );
        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));
        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer.clone(),
                trade_store,
                memory_store.clone(),
                chat_store,
                crate::AgentFactory::new(
                    Arc::new(StubAiClientFactory::new(vec![])),
                    8,
                    opentelemetry::global::meter("hathaway"),
                ),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );
        let input = ToolCall::new(
            "call-6".into(),
            ToolInput::SleepCommand(SleepInput {
                duration: Duration::from_secs(300),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(*output.value(), ToolOutput::SleepCommand(Ok(())));
        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(300)]);
    }

    async fn create_executor_with_sub_agent_responses(
        sub_agent_responses: Vec<Vec<Result<AiResponse<ToolCall<ToolInput>>, AiClientError>>>,
    ) -> Arc<ToolExecutor> {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );
        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));
        let meter = opentelemetry::global::meter("hathaway");
        let agent_factory = crate::AgentFactory::new(
            Arc::new(StubAiClientFactory::new(sub_agent_responses)),
            8,
            meter.clone(),
        );

        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store,
                memory_store,
                chat_store,
                agent_factory.clone(),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                &meter,
            )
            .await
            .unwrap(),
        );

        agent_factory.set_executor(&executor).await;

        executor
    }

    fn start_sub_agent_input(prompt: &str) -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-sub-agent-start".into(),
            ToolInput::SubAgentStartCommand(SubAgentStartInput {
                prompt: prompt.into(),
            }),
        )
    }

    fn stop_sub_agent_input(agent_id: &Uuid) -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-sub-agent-stop".into(),
            ToolInput::SubAgentStopCommand(SubAgentStopInput {
                agent_id: agent_id.to_string(),
            }),
        )
    }

    fn message_sub_agent_input(agent_id: &Uuid, message: &str) -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-sub-agent-message".into(),
            ToolInput::SubAgentMessageCommand(SubAgentMessageInput {
                agent_id: agent_id.to_string(),
                message: message.into(),
            }),
        )
    }

    #[tokio::test]
    async fn execute_sub_agent_start_command() {
        // The stub factory yields one sub-agent that returns no responses;
        // the sub-agent task exits on the first AI call.
        let executor =
            create_executor_with_sub_agent_responses(vec![vec![Err(AiClientError::new("stop"))]])
                .await;

        let output = executor
            .execute(&start_sub_agent_input("summarize AAPL"))
            .await;

        let ToolOutput::SubAgentStartCommand(Ok(start)) = output.value() else {
            panic!("expected sub-agent start success");
        };
        assert_eq!(start.agent_id.get_version_num(), 7);
    }

    #[tokio::test]
    async fn message_running_sub_agent() {
        let executor = create_executor_with_sub_agent_responses(vec![vec![Err(
            AiClientError::new("pending"),
        )]])
        .await;

        let start_output = executor
            .execute(&start_sub_agent_input("summarize AAPL"))
            .await;
        let ToolOutput::SubAgentStartCommand(Ok(start)) = start_output.value() else {
            panic!("expected sub-agent start success");
        };

        let message_output = executor
            .execute(&message_sub_agent_input(&start.agent_id, "follow up"))
            .await;

        assert_eq!(
            *message_output.value(),
            ToolOutput::SubAgentMessageCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn fail_messaging_unknown_sub_agent() {
        let executor = create_executor_with_sub_agent_responses(vec![]).await;
        let unknown_id = Uuid::now_v7();

        let output = executor
            .execute(&message_sub_agent_input(&unknown_id, "hello"))
            .await;

        let ToolOutput::SubAgentMessageCommand(Err(error)) = output.value() else {
            panic!("expected message failure");
        };
        assert!(error.to_string().contains("unknown agent"));
    }

    #[tokio::test]
    async fn stop_running_sub_agent() {
        let executor =
            create_executor_with_sub_agent_responses(vec![vec![Err(AiClientError::new("stop"))]])
                .await;

        let start_output = executor.execute(&start_sub_agent_input("hold")).await;
        let ToolOutput::SubAgentStartCommand(Ok(start)) = start_output.value() else {
            panic!("expected sub-agent start success");
        };

        let stop_output = executor
            .execute(&stop_sub_agent_input(&start.agent_id))
            .await;

        assert_eq!(
            *stop_output.value(),
            ToolOutput::SubAgentStopCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn fail_stopping_unknown_sub_agent() {
        let executor = create_executor_with_sub_agent_responses(vec![]).await;
        let unknown_id = Uuid::now_v7();

        let output = executor.execute(&stop_sub_agent_input(&unknown_id)).await;

        let ToolOutput::SubAgentStopCommand(Err(error)) = output.value() else {
            panic!("expected stop failure");
        };
        assert!(error.to_string().contains("unknown agent"));
    }

    #[tokio::test]
    async fn reject_invalid_sub_agent_id() {
        let executor = create_executor_with_sub_agent_responses(vec![]).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-bad".into(),
                ToolInput::SubAgentStopCommand(SubAgentStopInput {
                    agent_id: "not-a-uuid".into(),
                }),
            ))
            .await;

        let ToolOutput::SubAgentStopCommand(Err(error)) = output.value() else {
            panic!("expected validation failure");
        };
        assert!(error.to_string().contains("invalid sub-agent ID"));
    }

    #[tokio::test]
    async fn execute_order_analysis_query() {
        let (executor, _, _) = create_executor(vec![Utc::now(); 2]).await;

        let output = executor.execute(&analyze_limit_order_input()).await;

        let ToolOutput::OrderAnalysisQuery(Ok(analysis)) = output.value() else {
            panic!("expected analysis success");
        };
        assert_eq!(analysis.commission(), Decimal::ZERO);
        assert_eq!(analysis.commission_currency(), Currency::Usd);
    }

    #[tokio::test]
    async fn execute_order_analysis_query_with_enqueued_value() {
        let (executor, _, _) = create_executor_with_client(
            vec![Utc::now(); 2],
            StubBrokerClient::new(sample_cash(), sample_positions(), vec![])
                .enqueue_analysis(Ok(OrderAnalysis::new(Decimal::new(1_25, 2), Currency::Usd))),
            &opentelemetry::global::meter("hathaway"),
        )
        .await;

        let output = executor.execute(&analyze_limit_order_input()).await;

        let ToolOutput::OrderAnalysisQuery(Ok(analysis)) = output.value() else {
            panic!("expected analysis success");
        };
        assert_eq!(
            **analysis,
            OrderAnalysis::new(Decimal::new(1_25, 2), Currency::Usd),
        );
    }

    #[tokio::test]
    async fn skip_persistence_for_order_analysis_query() {
        let (executor, store, _) = create_executor(vec![Utc::now(); 2]).await;

        let output = executor.execute(&analyze_limit_order_input()).await;

        assert!(matches!(
            output.value(),
            ToolOutput::OrderAnalysisQuery(Ok(_)),
        ));
        assert!(
            store
                .orders(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn reject_order_analysis_query_with_short_rationale() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-analyze-short".into(),
            ToolInput::OrderAnalysisQuery(OrderSubmissionInput {
                order: OrderValue::new(
                    sample_contract().id(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "Too short".into(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::OrderAnalysisQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("rationale too short"));
    }

    #[tokio::test]
    async fn reject_order_analysis_for_unsubscribed_contract() {
        let (executor, _, _) = create_executor(vec![]).await;
        let input = ToolCall::new(
            "call-analyze-unsubscribed".into(),
            ToolInput::OrderAnalysisQuery(OrderSubmissionInput {
                order: OrderValue::new(
                    ContractId::new(999),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: "A sufficiently long rationale that satisfies the minimum length \
                            enforced by the tool executor configuration."
                    .into(),
            }),
        );

        let output = executor.execute(&input).await;
        let ToolOutput::OrderAnalysisQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("not subscribed"));
    }

    #[tokio::test]
    async fn propagate_order_analysis_failure() {
        let (executor, _, _) = create_executor_with_client(
            vec![Utc::now(); 2],
            StubBrokerClient::new(sample_cash(), sample_positions(), vec![]).enqueue_analysis(Err(
                crate::broker_client::BrokerClientError::new("margin exceeded"),
            )),
            &opentelemetry::global::meter("hathaway"),
        )
        .await;

        let output = executor.execute(&analyze_limit_order_input()).await;

        let ToolOutput::OrderAnalysisQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("margin exceeded"));
    }

    async fn create_executor_with_memory_store() -> (Arc<ToolExecutor>, Arc<TursoMemoryStore>) {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );
        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));
        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store,
                memory_store.clone(),
                chat_store,
                crate::AgentFactory::new(
                    Arc::new(StubAiClientFactory::new(vec![])),
                    8,
                    opentelemetry::global::meter("hathaway"),
                ),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        (executor, memory_store)
    }

    fn create_memory_input(key: &str, value: &str) -> ToolCall<ToolInput> {
        ToolCall::new(
            format!("call-create-{key}"),
            ToolInput::MemoryCreationCommand(MemoryCreationInput {
                key: key.into(),
                value: value.into(),
            }),
        )
    }

    #[tokio::test]
    async fn create_memory_creates_a_record() {
        let (executor, store) = create_executor_with_memory_store().await;

        let output = executor
            .execute(&create_memory_input(
                "earnings_run",
                "earnings momentum holds two days",
            ))
            .await;

        assert_eq!(*output.value(), ToolOutput::MemoryCreationCommand(Ok(())));

        let memory = store.get("earnings_run").await.unwrap().unwrap();
        assert_eq!(memory.value(), "earnings momentum holds two days");
    }

    #[tokio::test]
    async fn recall_memory_returns_the_active_memory() {
        let (executor, _) = create_executor_with_memory_store().await;

        executor
            .execute(&create_memory_input(
                "earnings_run",
                "earnings momentum holds two days",
            ))
            .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-recall".into(),
                ToolInput::MemoryRecallQuery(MemoryRecallInput {
                    key: "earnings_run".into(),
                }),
            ))
            .await;

        let ToolOutput::MemoryRecallQuery(Ok(Some(memory))) = output.value() else {
            panic!("expected recalled memory");
        };
        assert_eq!(memory.value(), "earnings momentum holds two days");
    }

    #[tokio::test]
    async fn recall_memory_returns_none_for_unknown_key() {
        let (executor, _) = create_executor_with_memory_store().await;

        let output = executor
            .execute(&ToolCall::new(
                "call-recall".into(),
                ToolInput::MemoryRecallQuery(MemoryRecallInput {
                    key: "missing".into(),
                }),
            ))
            .await;

        assert_eq!(*output.value(), ToolOutput::MemoryRecallQuery(Ok(None)),);
    }

    #[tokio::test]
    async fn list_memory_keys_returns_active_keys_newest_first() {
        let (executor, _) = create_executor_with_memory_store().await;

        executor
            .execute(&create_memory_input("older", "value"))
            .await;
        executor
            .execute(&create_memory_input("newer", "value"))
            .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-keys".into(),
                ToolInput::MemoryKeyListQuery,
            ))
            .await;

        let ToolOutput::MemoryKeyListQuery(Ok(keys)) = output.value() else {
            panic!("expected keys");
        };
        assert_eq!(keys, &["newer".to_owned(), "older".to_owned()]);
    }

    #[tokio::test]
    async fn delete_memory_removes_active_record() {
        let (executor, store) = create_executor_with_memory_store().await;

        store.create("doomed", "value").await.unwrap();

        let output = executor
            .execute(&ToolCall::new(
                "call-delete".into(),
                ToolInput::MemoryDeletionCommand(MemoryDeletionInput {
                    key: "doomed".into(),
                }),
            ))
            .await;

        assert_eq!(*output.value(), ToolOutput::MemoryDeletionCommand(Ok(())));
        assert!(store.get("doomed").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn delete_memory_silently_succeeds_for_unknown_key() {
        let (executor, _) = create_executor_with_memory_store().await;

        let output = executor
            .execute(&ToolCall::new(
                "call-delete".into(),
                ToolInput::MemoryDeletionCommand(MemoryDeletionInput {
                    key: "missing".into(),
                }),
            ))
            .await;

        assert_eq!(*output.value(), ToolOutput::MemoryDeletionCommand(Ok(())));
    }

    async fn create_executor_with_chat_store() -> (Arc<ToolExecutor>, Arc<TursoChatStore>) {
        let database = create_database_with_contracts(&[("AAPL", Currency::Usd)]).await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database.clone(), timer.clone()));
        let broker = Arc::new(
            Broker::try_new(
                Arc::new(StubBrokerClient::new(
                    sample_cash(),
                    sample_positions(),
                    vec![],
                )),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer.clone(),
            )
            .await
            .unwrap(),
        );
        let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));
        let executor = Arc::new(
            ToolExecutor::try_new(
                broker,
                total_value_calculator,
                timer,
                trade_store,
                memory_store,
                chat_store.clone(),
                crate::AgentFactory::new(
                    Arc::new(StubAiClientFactory::new(vec![])),
                    8,
                    opentelemetry::global::meter("hathaway"),
                ),
                Arc::new(PermanentJobProcessor::new()),
                ToolExecutorConfig::new(
                    [Currency::Usd].into(),
                    50,
                    Decimal::new(5, 2),
                    Decimal::new(5, 2),
                ),
                &opentelemetry::global::meter("hathaway"),
            )
            .await
            .unwrap(),
        );

        (executor, chat_store)
    }

    #[tokio::test]
    async fn send_chat_message_command_persists_message() {
        let (executor, store) = create_executor_with_chat_store().await;

        let group_id = store.create_group("traders").await.unwrap();

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-send".into(),
                ToolInput::ChatMessageSendCommand(crate::tool::ChatMessageSendInput {
                    group_id,
                    sender: "trader_a".into(),
                    content: "hello team".into(),
                }),
            ))
            .await;

        let ToolOutput::ChatMessageSendCommand(Ok(message)) = output.value() else {
            panic!("expected chat message send success");
        };
        assert_eq!(message.sender(), "trader_a");
        assert_eq!(message.content(), "hello team");

        let listed = store.messages(group_id, 10).await.unwrap();

        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].sender(), "trader_a");
        assert_eq!(listed[0].content(), "hello team");
    }

    #[tokio::test]
    async fn send_chat_message_fails_for_unknown_group() {
        let (executor, _) = create_executor_with_chat_store().await;

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-send-missing".into(),
                ToolInput::ChatMessageSendCommand(crate::tool::ChatMessageSendInput {
                    group_id: Uuid::now_v7(),
                    sender: "trader_a".into(),
                    content: "hello".into(),
                }),
            ))
            .await;

        let ToolOutput::ChatMessageSendCommand(Err(error)) = output.value() else {
            panic!("expected chat message send failure");
        };
        assert!(error.to_string().contains("not found"));
    }

    #[tokio::test]
    async fn list_chat_messages_query_returns_oldest_first() {
        let (executor, store) = create_executor_with_chat_store().await;

        let group_id = store.create_group("traders").await.unwrap();

        for content in ["first", "second", "third"] {
            executor
                .execute(&ToolCall::new(
                    format!("call-chat-send-{content}"),
                    ToolInput::ChatMessageSendCommand(crate::tool::ChatMessageSendInput {
                        group_id,
                        sender: "trader_a".into(),
                        content: content.into(),
                    }),
                ))
                .await;
        }

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-list-messages".into(),
                ToolInput::ChatMessageListQuery(crate::tool::ChatMessageListInput {
                    group_id,
                    limit: 10,
                }),
            ))
            .await;

        let ToolOutput::ChatMessageListQuery(Ok(messages)) = output.value() else {
            panic!("expected chat message list");
        };
        assert_eq!(
            messages
                .iter()
                .map(|message| message.content().to_owned())
                .collect::<Vec<_>>(),
            ["first", "second", "third"],
        );
    }

    mod tool_duration_metric {
        use super::*;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, SdkMeterProvider,
            data::{AggregatedMetrics, MetricData},
        };

        #[derive(Debug)]
        struct ToolDurationSample {
            name: String,
            count: u64,
            sum: f64,
        }

        fn build_meter_provider() -> (SdkMeterProvider, InMemoryMetricExporter) {
            let exporter = InMemoryMetricExporter::default();
            let provider = SdkMeterProvider::builder()
                .with_periodic_exporter(exporter.clone())
                .build();

            (provider, exporter)
        }

        fn collect_tool_duration_samples(
            exporter: &InMemoryMetricExporter,
        ) -> Vec<ToolDurationSample> {
            exporter
                .get_finished_metrics()
                .expect("metrics exported")
                .iter()
                .flat_map(|resource_metrics| resource_metrics.scope_metrics())
                .flat_map(|scope_metrics| scope_metrics.metrics())
                .filter(|metric| metric.name() == "tool.duration")
                .filter_map(|metric| match metric.data() {
                    AggregatedMetrics::F64(MetricData::Histogram(histogram)) => Some(histogram),
                    _ => None,
                })
                .flat_map(|histogram| histogram.data_points())
                .map(|point| ToolDurationSample {
                    name: point
                        .attributes()
                        .find(|attribute| attribute.key.as_str() == "name")
                        .map(|attribute| attribute.value.to_string())
                        .expect("name attribute present"),
                    count: point.count(),
                    sum: point.sum(),
                })
                .collect()
        }

        #[tokio::test]
        async fn record_for_non_sleep_tool() {
            let (provider, exporter) = build_meter_provider();
            let (executor, _, _) = create_executor_with_client(
                vec![],
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![]),
                &provider.meter("test"),
            )
            .await;

            executor
                .execute(&ToolCall::new("call".into(), ToolInput::PortfolioQuery))
                .await;

            provider.force_flush().unwrap();

            let samples = collect_tool_duration_samples(&exporter);
            let [sample] = samples.as_slice() else {
                panic!("expected one sample, got {samples:?}");
            };

            assert_eq!(sample.name, "portfolio_query");
            assert_eq!(sample.count, 1);
            assert!(sample.sum > 0.0);
        }

        #[tokio::test]
        async fn skip_sleep_command() {
            let (provider, exporter) = build_meter_provider();
            let (executor, _, _) = create_executor_with_client(
                vec![],
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![]),
                &provider.meter("test"),
            )
            .await;

            executor
                .execute(&ToolCall::new(
                    "call".into(),
                    ToolInput::SleepCommand(SleepInput {
                        duration: Duration::ZERO,
                    }),
                ))
                .await;

            provider.force_flush().unwrap();

            let samples = collect_tool_duration_samples(&exporter);
            assert!(samples.is_empty(), "expected no samples, got {samples:?}");
        }

        #[tokio::test]
        async fn record_for_failed_tool() {
            let (provider, exporter) = build_meter_provider();
            let (executor, _, _) = create_executor_with_client(
                vec![],
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![]),
                &provider.meter("test"),
            )
            .await;

            executor
                .execute(&ToolCall::new(
                    "call".into(),
                    ToolInput::ContractResolutionQuery(ContractResolutionInput {
                        contract_id: ContractId::new(999),
                    }),
                ))
                .await;

            provider.force_flush().unwrap();

            let samples = collect_tool_duration_samples(&exporter);
            let [sample] = samples.as_slice() else {
                panic!("expected one sample, got {samples:?}");
            };

            assert_eq!(sample.name, "contract_resolution_query");
            assert_eq!(sample.count, 1);
            assert!(sample.sum > 0.0);
        }

        #[tokio::test]
        async fn aggregate_repeated_executions() {
            let (provider, exporter) = build_meter_provider();
            let (executor, _, _) = create_executor_with_client(
                vec![],
                StubBrokerClient::new(sample_cash(), sample_positions(), vec![]),
                &provider.meter("test"),
            )
            .await;

            executor
                .execute(&ToolCall::new("call".into(), ToolInput::PortfolioQuery))
                .await;
            executor
                .execute(&ToolCall::new("call".into(), ToolInput::PortfolioQuery))
                .await;

            provider.force_flush().unwrap();

            let samples = collect_tool_duration_samples(&exporter);
            let [sample] = samples.as_slice() else {
                panic!("expected one sample, got {samples:?}");
            };

            assert_eq!(sample.name, "portfolio_query");
            assert_eq!(sample.count, 2);
            assert!(sample.sum > 0.0);
        }
    }

    mod position_value {
        use super::*;

        #[test]
        fn use_market_price_when_available() {
            assert_eq!(
                ToolExecutor::position_value(
                    ContractId::new(0),
                    &Position::new(Decimal::new(5, 0), Decimal::new(140_00, 2)),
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
                    ContractId::new(0),
                    &Position::new(Decimal::new(5, 0), Decimal::new(140_00, 2)),
                    &HashMap::new(),
                ),
                Decimal::new(700_00, 2),
            );
        }
    }

    mod validate_sell_quantity {
        use super::*;

        fn sell_order(quantity: Decimal) -> OrderValue {
            OrderValue::new(
                sample_contract().id(),
                OrderSide::Sell,
                OrderType::Market,
                quantity,
                TimeInForce::FillOrKill,
            )
        }

        fn portfolio_with_position(quantity: Decimal) -> Portfolio {
            Portfolio::new(
                sample_cash(),
                [(
                    sample_contract().id(),
                    Position::new(quantity, Decimal::new(150_00, 2)),
                )]
                .into(),
            )
        }

        #[test]
        fn accept_quantity_below_position() {
            assert!(
                ToolExecutor::validate_sell_quantity(
                    &portfolio_with_position(Decimal::new(10, 0)),
                    &sell_order(Decimal::new(1, 0)),
                )
                .is_ok()
            );
        }

        #[test]
        fn accept_quantity_equal_to_position() {
            assert!(
                ToolExecutor::validate_sell_quantity(
                    &portfolio_with_position(Decimal::new(10, 0)),
                    &sell_order(Decimal::new(10, 0)),
                )
                .is_ok()
            );
        }

        #[test]
        fn reject_quantity_above_position() {
            assert!(
                ToolExecutor::validate_sell_quantity(
                    &portfolio_with_position(Decimal::new(10, 0)),
                    &sell_order(Decimal::new(11, 0)),
                )
                .is_err()
            );
        }

        #[test]
        fn reject_quantity_without_position() {
            assert!(
                ToolExecutor::validate_sell_quantity(
                    &Portfolio::new(sample_cash(), Default::default()),
                    &sell_order(Decimal::new(1, 0)),
                )
                .is_err()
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
                        TimeInForce::FillOrKill,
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
                        TimeInForce::FillOrKill,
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
                        TimeInForce::FillOrKill,
                    ),
                    &HashMap::new(),
                )
                .is_err()
            );
        }
    }
}
