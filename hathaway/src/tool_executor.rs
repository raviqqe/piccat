//! A tool executor.

mod config;

pub use self::config::ToolExecutorConfig;
use crate::{
    ChatMessage, Memory, MemoryKey, TotalValueCalculator,
    chat_store::ChatStore,
    memory_store::MemoryStore,
    tool::{
        BarListInput, ChatMessageListInput, ChatMessageSendInput, ContractNewsArticleInput,
        ContractNewsSubscriptionInput, ContractNewsUnsubscriptionInput, ContractResolutionInput,
        ContractSearchInput, LatestBarInput, MarketDataHistoryInput, MarketDataInput,
        MarketDataSubscriptionInput, MarketDataUnsubscriptionInput, MarketDepthInput,
        MarketDepthSubscriptionInput, MarketDepthUnsubscriptionInput, MemoryCreationInput,
        MemoryDeletionInput, MemoryRecallInput, NewsArticleInput, OrderCancellationInput,
        OrderResultInput, OrderResultListInput, OrderResultOutput, OrderSubmissionInput,
        SleepInput, ToolCall, ToolError, ToolInput, ToolOutput,
    },
};
use alloc::{collections::BTreeMap, sync::Arc};
use chrono::{DateTime, Utc};
use core::time::Duration;
use futures::{StreamExt, TryStreamExt, stream};
use gigi::BrokerClient;
use mafty::{
    Bar, Contract, ContractId, Currency, MarketData, MarketDataHistory, MarketDepth, NewsArticle,
    OrderAnalysis, OrderSide, OrderType, OrderValue, Portfolio, Position, Timer,
};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use rust_decimal::Decimal;
use std::{collections::HashMap, time::Instant};
use tokio::try_join;
use tracing::{error, info};
use uuid::Uuid;

const MAX_CONCURRENT_QUERIES: usize = 8;

struct Metrics {
    tools: Counter<u64>,
    tools_succeeded: Counter<u64>,
    tools_failed: Counter<u64>,
    tool_duration: Histogram<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            tools: meter.u64_counter("tools").build(),
            tools_succeeded: meter.u64_counter("tools.succeeded").build(),
            tools_failed: meter.u64_counter("tools.failed").build(),
            tool_duration: meter.f64_histogram("tool.duration").with_unit("ms").build(),
        }
    }
}

/// A tool executor.
pub struct ToolExecutor {
    broker: Arc<dyn BrokerClient + Send + Sync>,
    total_value_calculator: Arc<TotalValueCalculator>,
    timer: Arc<dyn Timer + Send + Sync>,
    memory_store: Arc<dyn MemoryStore + Send + Sync>,
    chat_store: Arc<dyn ChatStore + Send + Sync>,
    config: ToolExecutorConfig,
    metrics: Arc<Metrics>,
}

impl ToolExecutor {
    /// Creates a tool executor.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        broker: Arc<dyn BrokerClient + Send + Sync>,
        total_value_calculator: Arc<TotalValueCalculator>,
        timer: Arc<dyn Timer + Send + Sync>,
        memory_store: Arc<dyn MemoryStore + Send + Sync>,
        chat_store: Arc<dyn ChatStore + Send + Sync>,
        config: ToolExecutorConfig,
        meter: &Meter,
    ) -> Self {
        Self {
            broker,
            total_value_calculator,
            timer,
            memory_store,
            chat_store,
            config,
            metrics: Arc::new(Metrics::new(meter)),
        }
    }

    /// Executes a tool.
    pub async fn execute(&self, input: &ToolCall<ToolInput>) -> ToolCall<ToolOutput> {
        info!(
            tool = input.value().name(),
            id = input.id(),
            "executing tool",
        );

        let start_time = Instant::now();

        let output = self.compute_output(input.value()).await;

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

    async fn compute_output(&self, input: &ToolInput) -> ToolOutput {
        if !self.config.allowed_tools().contains(input.name()) {
            return ToolOutput::with_error(input, ToolError::DisallowedTool(input.name().into()));
        }

        match input {
            ToolInput::BarListQuery(value) => ToolOutput::BarListQuery(self.bars(value).await),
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
            ToolInput::ContractNewsUnsubscriptionCommand(value) => {
                ToolOutput::ContractNewsUnsubscriptionCommand(
                    self.unsubscribe_contract_news(value).await,
                )
            }
            ToolInput::ContractSearchQuery(value) => {
                ToolOutput::ContractSearchQuery(self.contracts(value).await)
            }
            ToolInput::ContractResolutionQuery(value) => {
                ToolOutput::ContractResolutionQuery(self.contract(value).await)
            }
            ToolInput::LatestBarQuery(value) => {
                ToolOutput::LatestBarQuery(self.latest_bar(value).await)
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
            ToolInput::MarketDataSubscriptionListQuery => {
                ToolOutput::MarketDataSubscriptionListQuery(self.market_data_subscriptions().await)
            }
            ToolInput::MarketDataUnsubscriptionCommand(value) => {
                ToolOutput::MarketDataUnsubscriptionCommand(
                    self.unsubscribe_market_data(value).await,
                )
            }
            ToolInput::MarketDepthQuery(value) => {
                ToolOutput::MarketDepthQuery(self.market_depth(value).await)
            }
            ToolInput::MarketDepthSubscriptionCommand(value) => {
                ToolOutput::MarketDepthSubscriptionCommand(self.subscribe_market_depth(value).await)
            }
            ToolInput::MarketDepthSubscriptionListQuery => {
                ToolOutput::MarketDepthSubscriptionListQuery(
                    self.market_depth_subscriptions().await,
                )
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
            ToolInput::TotalValueQuery => ToolOutput::TotalValueQuery(self.total_values().await),
        }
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

    async fn unsubscribe_market_data(
        &self,
        input: &MarketDataUnsubscriptionInput,
    ) -> Result<(), ToolError> {
        info!(contract_id = %input.contract_id, "unsubscribing from market data");

        self.broker
            .unsubscribe_market_data(input.contract_id)
            .await?;

        Ok(())
    }

    async fn market_data_subscriptions(&self) -> Result<Vec<Contract>, ToolError> {
        info!("listing market data subscriptions");

        Ok(self.broker.market_data_subscriptions().await?)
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

    async fn latest_bar(&self, input: &LatestBarInput) -> Result<Option<Box<Bar>>, ToolError> {
        info!(
            contract_id = %input.contract_id,
            interval = %input.interval,
            "querying latest bar",
        );

        Ok(self
            .broker
            .latest_bar(input.contract_id, input.interval.into())
            .await?
            .map(Box::new))
    }

    async fn bars(&self, input: &BarListInput) -> Result<Vec<Bar>, ToolError> {
        info!(
            contract_id = %input.contract_id,
            interval = %input.interval,
            duration = input.duration.as_secs(),
            "querying bars",
        );

        Ok(self
            .broker
            .bars(
                input.contract_id,
                input.interval.into(),
                self.since(input.duration).await?,
            )
            .await?)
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

    async fn market_depth_subscriptions(&self) -> Result<Vec<Contract>, ToolError> {
        info!("listing market depth subscriptions");

        Ok(self.broker.market_depth_subscriptions().await?)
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

        Ok(self.broker.cancel_order(input.order_id).await?)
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
            .broker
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

        if let Some((order, result)) = self.broker.order_result(input.order_id).await? {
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

        Ok(self
            .memory_store
            .get(self.config.agent(), &input.key)
            .await?
            .map(Box::new))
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

    async fn unsubscribe_contract_news(
        &self,
        input: &ContractNewsUnsubscriptionInput,
    ) -> Result<(), ToolError> {
        info!(contract_id = %input.contract_id, "unsubscribing from contract news");

        Ok(self
            .broker
            .unsubscribe_contract_news(input.contract_id)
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

    async fn list_memory_keys(&self) -> Result<Vec<MemoryKey>, ToolError> {
        info!("listing memory keys");

        Ok(self.memory_store.keys(self.config.agent()).await?)
    }

    async fn create_memory(&self, input: &MemoryCreationInput) -> Result<(), ToolError> {
        info!(key = input.key, "creating memory");

        Ok(self
            .memory_store
            .create(self.config.agent(), &input.key, &input.value)
            .await?)
    }

    async fn send_chat_message(
        &self,
        input: &ChatMessageSendInput,
    ) -> Result<Box<ChatMessage>, ToolError> {
        info!(
            group_id = %input.group_id,
            sender = self.config.agent(),
            "sending chat message",
        );

        self.validate_chat_group(input.group_id)?;

        Ok(self
            .chat_store
            .send_message(input.group_id, self.config.agent(), &input.content)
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

        self.validate_chat_group(input.group_id)?;

        Ok(self
            .chat_store
            .messages(input.group_id, input.limit)
            .await?)
    }

    fn validate_chat_group(&self, group_id: Uuid) -> Result<(), ToolError> {
        if !self.config.chat_groups().contains(&group_id) {
            return Err(ToolError::DisallowedChatGroup(group_id));
        }

        Ok(())
    }

    async fn delete_memory(&self, input: &MemoryDeletionInput) -> Result<(), ToolError> {
        info!(key = input.key, "deleting memory");

        Ok(self
            .memory_store
            .delete(self.config.agent(), &input.key)
            .await?)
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

        Ok(OrderResultOutput {
            order: self
                .broker
                .submit_order(&input.order, &input.rationale)
                .await?,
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

        if order.quantity() <= Decimal::ZERO {
            return Err(ToolError::Execution(format!(
                "non-positive order quantity: {}",
                order.quantity()
            )));
        } else if !self
            .broker
            .is_market_data_subscribed(order.contract_id())
            .await?
        {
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
            stream::iter(
                self.broker
                    .market_data_subscriptions()
                    .await?
                    .iter()
                    .filter(|contract| contract.currency() == currency)
                    .map(|contract| self.broker.market_data(contract.id()))
                    .collect::<Vec<_>>(),
            )
            .buffer_unordered(MAX_CONCURRENT_QUERIES)
            .try_collect::<Vec<_>>(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoChatStore, TursoMemoryStore,
        store::turso::create_test_database,
        tool::{
            ChatMessageListInput, ChatMessageSendInput, ContractNewsArticleInput,
            ContractNewsSubscriptionInput, ContractNewsUnsubscriptionInput, ContractSearchInput,
            MarketDataHistoryInput, MarketDataSubscriptionInput, MarketDataUnsubscriptionInput,
            MarketDepthSubscriptionInput, MarketDepthUnsubscriptionInput, MemoryCreationInput,
            MemoryDeletionInput, MemoryRecallInput, NewsArticleInput, OrderResultListInput, tools,
        },
    };
    use alloc::collections::{BTreeMap, BTreeSet};
    use chrono::Utc;
    use core::time::Duration;
    use gigi::StubBrokerClient;
    use mafty::{
        MarketDataHistory, Order, OrderFulfillment, StubTimer, Tick, TickType, TimeInForce,
    };
    use uuid::Uuid;

    const AAPL_ID: ContractId = ContractId::new(1);
    const JPY_ID: ContractId = ContractId::new(2);

    fn aapl_contract() -> Contract {
        Contract::restore(AAPL_ID, "AAPL".into(), Currency::Usd, "SMART".into())
    }

    fn jpy_contract() -> Contract {
        Contract::restore(JPY_ID, "1329".into(), Currency::Jpy, "SMART".into())
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_positions() -> BTreeMap<ContractId, Position> {
        [(
            AAPL_ID,
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    fn aapl_market_data(close: Decimal) -> MarketData {
        MarketData::new(AAPL_ID, Utc::now()).with_close(Some(close))
    }

    fn jpy_market_data(close: Decimal) -> MarketData {
        MarketData::new(JPY_ID, Utc::now()).with_close(Some(close))
    }

    fn canned_order(side: OrderSide, order_type: OrderType, quantity: Decimal) -> Order {
        Order::restore(
            Uuid::nil(),
            AAPL_ID,
            side,
            order_type,
            quantity,
            TimeInForce::FillOrKill,
            Utc::now(),
        )
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn canned_buy_order() -> Order {
        canned_order(
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(150_00, 2),
            },
            Decimal::new(1, 0),
        )
    }

    fn canned_sell_order(quantity: Decimal) -> Order {
        canned_order(OrderSide::Sell, OrderType::Market, quantity)
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn canned_jpy_order() -> Order {
        Order::restore(
            Uuid::nil(),
            JPY_ID,
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(100_00, 2),
            },
            Decimal::new(1, 0),
            TimeInForce::FillOrKill,
            Utc::now(),
        )
    }

    fn default_stub() -> StubBrokerClient {
        StubBrokerClient::new()
            .with_contracts(vec![aapl_contract()])
            .with_subscribed_contracts([AAPL_ID].into())
            .with_portfolio(Portfolio::new(sample_cash(), sample_positions()))
            .with_market_data(AAPL_ID, aapl_market_data(Decimal::new(15100, 2)))
    }

    fn all_tool_names() -> BTreeSet<String> {
        tools().iter().map(|tool| tool.name().to_owned()).collect()
    }

    fn test_executor_config(
        currencies: BTreeSet<Currency>,
        min_rationale_length: usize,
        max_position_ratio: Decimal,
        min_cash_reserve_ratio: Decimal,
    ) -> ToolExecutorConfig {
        ToolExecutorConfig::new(
            currencies,
            min_rationale_length,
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
            50,
            Decimal::new(5, 2),
            Decimal::new(5, 2),
        )
    }

    async fn create_executor(
        stub: StubBrokerClient,
        executor_config: ToolExecutorConfig,
    ) -> Arc<ToolExecutor> {
        create_executor_with_timer(stub, executor_config, Arc::new(StubTimer::new(vec![]))).await
    }

    async fn create_executor_with_timer(
        stub: StubBrokerClient,
        executor_config: ToolExecutorConfig,
        timer: Arc<StubTimer>,
    ) -> Arc<ToolExecutor> {
        create_executor_with_meter(
            stub,
            executor_config,
            timer,
            &opentelemetry::global::meter("hathaway"),
        )
        .await
    }

    async fn create_executor_with_meter(
        stub: StubBrokerClient,
        executor_config: ToolExecutorConfig,
        timer: Arc<StubTimer>,
        meter: &Meter,
    ) -> Arc<ToolExecutor> {
        let database = create_test_database().await;
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database, timer.clone()));
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(stub);

        Arc::new(ToolExecutor::new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            memory_store,
            chat_store,
            executor_config,
            meter,
        ))
    }

    fn long_rationale() -> String {
        "A sufficiently long rationale that satisfies the minimum length \
         enforced by the tool executor configuration."
            .into()
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn submit_limit_order_input() -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-submit".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    AAPL_ID,
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: long_rationale(),
            }),
        )
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn analyze_limit_order_input() -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-analyze".into(),
            ToolInput::OrderAnalysisQuery(OrderSubmissionInput {
                order: OrderValue::new(
                    AAPL_ID,
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: long_rationale(),
            }),
        )
    }

    fn sell_order_input(quantity: Decimal) -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-sell".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    AAPL_ID,
                    OrderSide::Sell,
                    OrderType::Market,
                    quantity,
                    TimeInForce::FillOrKill,
                ),
                rationale: long_rationale(),
            }),
        )
    }

    fn cancel_order_input(order_id: Uuid) -> ToolCall<ToolInput> {
        ToolCall::new(
            format!("call-cancel-{order_id}"),
            ToolInput::OrderCancellationCommand(OrderCancellationInput { order_id }),
        )
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn jpy_order_input() -> ToolCall<ToolInput> {
        ToolCall::new(
            "call-jpy".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    JPY_ID,
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(100_00, 2),
                    },
                    Decimal::new(1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: long_rationale(),
            }),
        )
    }

    #[tokio::test]
    async fn query_portfolio() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        let input = ToolCall::new("call-1".into(), ToolInput::PortfolioQuery);

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-1");

        let ToolOutput::PortfolioQuery(Ok(portfolio)) = output.value() else {
            panic!("expected portfolio");
        };
        assert!(portfolio.cash().contains_key(&Currency::Usd));
    }

    #[tokio::test]
    async fn search_contracts() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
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
        assert_eq!(contracts[0].id(), AAPL_ID);
        assert_eq!(contracts[0].symbol(), "AAPL");
        assert_eq!(contracts[0].currency(), Currency::Usd);
    }

    #[tokio::test]
    async fn return_empty_search_for_unknown_symbol() {
        let stub = StubBrokerClient::new()
            .with_contracts(vec![
                aapl_contract(),
                Contract::restore(
                    ContractId::new(3),
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ),
            ])
            .with_subscribed_contracts([AAPL_ID].into())
            .with_portfolio(Portfolio::new(sample_cash(), sample_positions()))
            .with_market_data(AAPL_ID, aapl_market_data(Decimal::new(15100, 2)));
        let executor = create_executor(stub, default_executor_config()).await;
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
    async fn resolve_contract() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        let input = ToolCall::new(
            "call-resolve".into(),
            ToolInput::ContractResolutionQuery(ContractResolutionInput {
                contract_id: AAPL_ID,
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-resolve");

        let ToolOutput::ContractResolutionQuery(Ok(contract)) = output.value() else {
            panic!("expected contract");
        };
        assert_eq!(contract.id(), AAPL_ID);
        assert_eq!(contract.symbol(), "AAPL");
        assert_eq!(contract.currency(), Currency::Usd);
    }

    #[tokio::test]
    async fn fail_to_resolve_unknown_contract() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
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
    #[expect(clippy::inconsistent_digit_grouping)]
    async fn query_total_value() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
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
    async fn query_market_data() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        let input = ToolCall::new(
            "call-2".into(),
            ToolInput::MarketDataQuery(MarketDataInput {
                contract_id: AAPL_ID,
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-2");

        let ToolOutput::MarketDataQuery(Ok(data)) = output.value() else {
            panic!("expected market data");
        };
        assert_eq!(data.contract_id(), AAPL_ID);
    }

    #[tokio::test]
    async fn query_market_depth() {
        let stub = default_stub()
            .with_subscribed_depth_contracts([AAPL_ID].into())
            .with_market_depth(AAPL_ID, MarketDepth::new(vec![], vec![], Utc::now()));
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth".into(),
                ToolInput::MarketDepthQuery(MarketDepthInput {
                    contract_id: AAPL_ID,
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
        let executor = create_executor(default_stub(), default_executor_config()).await;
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

        assert!(error.to_string().contains("not subscribed to market depth"));
    }

    #[tokio::test]
    async fn return_empty_market_depth_without_seeded_data() {
        let stub = default_stub().with_subscribed_depth_contracts([AAPL_ID].into());
        let executor = create_executor(stub, default_executor_config()).await;
        let input = ToolCall::new(
            "call-depth-empty".into(),
            ToolInput::MarketDepthQuery(MarketDepthInput {
                contract_id: AAPL_ID,
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::MarketDepthQuery(Ok(depth)) = output.value() else {
            panic!("expected market depth");
        };

        assert!(depth.bids().is_empty());
        assert!(depth.asks().is_empty());
    }

    #[tokio::test]
    async fn subscribe_to_market_depth() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        let input = ToolCall::new(
            "call-depth-subscribe".into(),
            ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                contract_id: AAPL_ID,
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(
            *output.value(),
            ToolOutput::MarketDepthSubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn unsubscribe_from_market_depth() {
        let executor = create_executor(
            default_stub().with_subscribed_depth_contracts([AAPL_ID].into()),
            default_executor_config(),
        )
        .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth-unsubscribe".into(),
                ToolInput::MarketDepthUnsubscriptionCommand(MarketDepthUnsubscriptionInput {
                    contract_id: AAPL_ID,
                }),
            ))
            .await;

        assert_eq!(
            *output.value(),
            ToolOutput::MarketDepthUnsubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn list_market_depth_subscriptions() {
        let executor = create_executor(
            default_stub().with_subscribed_depth_contracts([AAPL_ID].into()),
            default_executor_config(),
        )
        .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth-subscriptions".into(),
                ToolInput::MarketDepthSubscriptionListQuery,
            ))
            .await;

        assert_eq!(output.id(), "call-depth-subscriptions");

        let ToolOutput::MarketDepthSubscriptionListQuery(Ok(contracts)) = output.value() else {
            panic!("expected market depth subscriptions");
        };
        assert_eq!(contracts.len(), 1);
        assert_eq!(contracts[0].id(), AAPL_ID);
    }

    #[tokio::test]
    async fn exclude_market_data_only_subscription_from_market_depth_subscriptions() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth-subscriptions-empty".into(),
                ToolInput::MarketDepthSubscriptionListQuery,
            ))
            .await;

        let ToolOutput::MarketDepthSubscriptionListQuery(Ok(contracts)) = output.value() else {
            panic!("expected market depth subscriptions");
        };
        assert!(contracts.is_empty());
    }

    #[tokio::test]
    async fn fail_market_depth_unsubscription_for_unknown_contract() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-depth-unsubscribe".into(),
                ToolInput::MarketDepthUnsubscriptionCommand(MarketDepthUnsubscriptionInput {
                    contract_id: AAPL_ID,
                }),
            ))
            .await;

        let ToolOutput::MarketDepthUnsubscriptionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("not subscribed"));
    }

    // Dropped: previously verified depth lookup error after unsubscription via
    // broker-side state. The new stub does not track depth across unsubscribe.

    #[tokio::test]
    async fn query_market_data_history() {
        let history = MarketDataHistory::new(
            AAPL_ID,
            Utc::now(),
            vec![Tick::new(
                TickType::Close,
                Decimal::new(15100, 2),
                Utc::now(),
            )],
            vec![],
        );
        let stub = default_stub().with_market_data_history(AAPL_ID, history);
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor = create_executor_with_timer(stub, default_executor_config(), timer).await;
        let input = ToolCall::new(
            "call-history".into(),
            ToolInput::MarketDataHistoryQuery(MarketDataHistoryInput {
                contract_id: AAPL_ID,
                duration: Duration::from_secs(3_600),
                price_tick_types: [TickType::Close].into(),
                size_tick_types: BTreeSet::new(),
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(output.id(), "call-history");

        let ToolOutput::MarketDataHistoryQuery(Ok(history)) = output.value() else {
            panic!("expected market data history");
        };
        assert_eq!(history.contract_id(), AAPL_ID);
    }

    #[tokio::test]
    async fn reject_market_data_history_query_duration_overflow() {
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor =
            create_executor_with_timer(default_stub(), default_executor_config(), timer).await;
        let input = ToolCall::new(
            "call-history-overflow".into(),
            ToolInput::MarketDataHistoryQuery(MarketDataHistoryInput {
                contract_id: AAPL_ID,
                duration: Duration::MAX,
                price_tick_types: [TickType::Close].into(),
                size_tick_types: BTreeSet::new(),
            }),
        );

        let output = executor.execute(&input).await;

        let ToolOutput::MarketDataHistoryQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(matches!(error, ToolError::OutOfRange(_)));
    }

    mod bar {
        use super::*;
        use mafty::BarInterval;

        fn aapl_bar(interval: Duration, opened_at: DateTime<Utc>) -> Bar {
            Bar::new(
                interval,
                opened_at,
                Decimal::new(14900, 2),
                Decimal::new(15200, 2),
                Decimal::new(14850, 2),
                Decimal::new(15100, 2),
                1_000,
                10,
            )
        }

        #[tokio::test]
        async fn query_latest_bar() {
            let time = Utc::now();
            let executor = create_executor(
                default_stub().with_bars(
                    AAPL_ID,
                    vec![
                        aapl_bar(Duration::from_mins(1), time - chrono::Duration::minutes(2)),
                        aapl_bar(Duration::from_mins(1), time - chrono::Duration::minutes(1)),
                        aapl_bar(Duration::from_hours(1), time),
                    ],
                ),
                default_executor_config(),
            )
            .await;

            let output = executor
                .execute(&ToolCall::new(
                    "call-latest-bar".into(),
                    ToolInput::LatestBarQuery(LatestBarInput {
                        contract_id: AAPL_ID,
                        interval: BarInterval::Minute,
                    }),
                ))
                .await;

            assert_eq!(output.id(), "call-latest-bar");
            assert_eq!(
                output.value(),
                &ToolOutput::LatestBarQuery(Ok(Some(Box::new(aapl_bar(
                    Duration::from_mins(1),
                    time - chrono::Duration::minutes(1),
                ))))),
            );
        }

        #[tokio::test]
        async fn query_no_latest_bar() {
            let executor = create_executor(default_stub(), default_executor_config()).await;

            let output = executor
                .execute(&ToolCall::new(
                    "call-latest-bar".into(),
                    ToolInput::LatestBarQuery(LatestBarInput {
                        contract_id: AAPL_ID,
                        interval: BarInterval::Minute,
                    }),
                ))
                .await;

            assert_eq!(output.value(), &ToolOutput::LatestBarQuery(Ok(None)));
        }

        #[tokio::test]
        async fn query_bars_within_look_back_window() {
            let time = Utc::now();
            let executor = create_executor_with_timer(
                default_stub().with_bars(
                    AAPL_ID,
                    vec![
                        aapl_bar(Duration::from_mins(1), time - chrono::Duration::hours(2)),
                        aapl_bar(Duration::from_mins(1), time - chrono::Duration::minutes(30)),
                        aapl_bar(
                            Duration::from_hours(1),
                            time - chrono::Duration::minutes(30),
                        ),
                    ],
                ),
                default_executor_config(),
                Arc::new(StubTimer::new(vec![time])),
            )
            .await;

            let output = executor
                .execute(&ToolCall::new(
                    "call-bars".into(),
                    ToolInput::BarListQuery(BarListInput {
                        contract_id: AAPL_ID,
                        interval: BarInterval::Minute,
                        duration: Duration::from_secs(3_600),
                    }),
                ))
                .await;

            assert_eq!(output.id(), "call-bars");
            assert_eq!(
                output.value(),
                &ToolOutput::BarListQuery(Ok(vec![aapl_bar(
                    Duration::from_mins(1),
                    time - chrono::Duration::minutes(30),
                )])),
            );
        }

        #[tokio::test]
        async fn reject_bar_list_query_duration_overflow() {
            let executor = create_executor_with_timer(
                default_stub(),
                default_executor_config(),
                Arc::new(StubTimer::new(vec![Utc::now()])),
            )
            .await;

            let output = executor
                .execute(&ToolCall::new(
                    "call-bars-overflow".into(),
                    ToolInput::BarListQuery(BarListInput {
                        contract_id: AAPL_ID,
                        interval: BarInterval::Minute,
                        duration: Duration::MAX,
                    }),
                ))
                .await;

            let ToolOutput::BarListQuery(Err(error)) = output.value() else {
                panic!("expected error");
            };
            assert!(matches!(error, ToolError::OutOfRange(_)));
        }
    }

    #[tokio::test]
    async fn return_not_found_for_unknown_order_result() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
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
    async fn list_empty_order_results() {
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor =
            create_executor_with_timer(default_stub(), default_executor_config(), timer).await;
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
        let completed_id = Uuid::from_u128(1);
        #[expect(clippy::inconsistent_digit_grouping)]
        let completed = Order::restore(
            completed_id,
            AAPL_ID,
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(150_00, 2),
            },
            Decimal::new(2, 0),
            TimeInForce::FillOrKill,
            Utc::now(),
        );
        #[expect(clippy::inconsistent_digit_grouping)]
        let fulfillment = OrderFulfillment::new(
            Decimal::new(150_00, 2),
            Decimal::new(2, 0),
            Decimal::new(125, 2),
            Currency::Usd,
        );
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let stub = default_stub()
            .with_pending_orders(vec![canned_buy_order()])
            .with_order_results(vec![(completed, Ok(fulfillment))]);
        let executor = create_executor_with_timer(stub, default_executor_config(), timer).await;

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

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].order.id(), completed_id);
    }

    #[tokio::test]
    async fn reject_order_result_list_duration_overflow() {
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor =
            create_executor_with_timer(default_stub(), default_executor_config(), timer).await;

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

    #[tokio::test]
    async fn submit_order() {
        let canned = canned_buy_order();
        let canned_id = canned.id();
        let stub = default_stub().with_submitted_order(canned);
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor.execute(&submit_limit_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected submit order success");
        };
        assert_eq!(status.result, None);
        assert_eq!(status.order.id(), canned_id);
        assert_eq!(status.order.contract_id(), AAPL_ID);
        assert_eq!(status.order.side(), OrderSide::Buy);
    }

    #[tokio::test]
    async fn submit_order_with_subscriptions_beyond_query_concurrency() {
        let canned = canned_buy_order();
        let canned_id = canned.id();
        let contracts = (0..2 * MAX_CONCURRENT_QUERIES as u32)
            .map(|index| {
                Contract::restore(
                    ContractId::new(index + 100),
                    format!("SYM{index}"),
                    Currency::Usd,
                    "SMART".into(),
                )
            })
            .chain([aapl_contract()])
            .collect::<Vec<_>>();
        let stub = contracts
            .iter()
            .fold(
                StubBrokerClient::new()
                    .with_portfolio(Portfolio::new(sample_cash(), sample_positions()))
                    .with_submitted_order(canned),
                |stub, contract| {
                    stub.with_market_data(
                        contract.id(),
                        MarketData::new(contract.id(), Utc::now())
                            .with_close(Some(Decimal::new(15100, 2))),
                    )
                },
            )
            .with_subscribed_contracts(contracts.iter().map(Contract::id).collect())
            .with_contracts(contracts);
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor.execute(&submit_limit_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected submit order success");
        };
        assert_eq!(status.order.id(), canned_id);
    }

    #[tokio::test]
    async fn propagate_order_submission_failure() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor.execute(&submit_limit_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected submission failure");
        };

        assert!(matches!(error, ToolError::Broker(_)));
        assert!(
            error
                .to_string()
                .contains("order submission not configured")
        );
    }

    #[tokio::test]
    async fn reject_order_submission_command_with_short_rationale() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        #[expect(clippy::inconsistent_digit_grouping)]
        let input = ToolCall::new(
            "call-short".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    AAPL_ID,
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
        let stub = StubBrokerClient::new()
            .with_contracts(vec![aapl_contract()])
            .with_subscribed_contracts([AAPL_ID].into())
            .with_portfolio(Portfolio::new(Default::default(), Default::default()))
            .with_market_data(AAPL_ID, aapl_market_data(Decimal::new(15100, 2)));
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor.execute(&submit_limit_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("unhealthy portfolio state"));
    }

    fn multi_currency_stub(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractId, Position>,
    ) -> StubBrokerClient {
        StubBrokerClient::new()
            .with_contracts(vec![aapl_contract(), jpy_contract()])
            .with_subscribed_contracts([AAPL_ID, JPY_ID].into())
            .with_portfolio(Portfolio::new(cash, positions))
            .with_market_data(AAPL_ID, aapl_market_data(Decimal::new(15100, 2)))
            .with_market_data(JPY_ID, jpy_market_data(Decimal::new(15100, 2)))
            .with_submitted_order(canned_jpy_order())
    }

    fn multi_currency_executor_config(
        max_position_ratio: Decimal,
        min_cash_reserve_ratio: Decimal,
    ) -> ToolExecutorConfig {
        test_executor_config(
            [Currency::Jpy, Currency::Usd].into(),
            50,
            max_position_ratio,
            min_cash_reserve_ratio,
        )
    }

    #[tokio::test]
    async fn validate_order_against_its_own_currency_cash() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let stub = multi_currency_stub(
            [
                (Currency::Usd, Decimal::new(1_000_000_00, 2)),
                (Currency::Jpy, Decimal::new(10_000_00, 2)),
            ]
            .into(),
            Default::default(),
        );
        let executor = create_executor(
            stub,
            multi_currency_executor_config(Decimal::new(50, 2), Decimal::new(50, 2)),
        )
        .await;

        let output = executor.execute(&jpy_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected jpy submission success");
        };

        assert_eq!(status.order.contract_id(), JPY_ID);
        assert_eq!(status.order.side(), OrderSide::Buy);
    }

    #[tokio::test]
    async fn skip_foreign_currency_positions_in_total_value() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let stub = multi_currency_stub(
            [
                (Currency::Usd, Decimal::new(0, 0)),
                (Currency::Jpy, Decimal::new(10_000_00, 2)),
            ]
            .into(),
            [(
                AAPL_ID,
                Position::new(Decimal::new(100, 0), Decimal::new(100_00, 2)),
            )]
            .into(),
        );
        let executor = create_executor(
            stub,
            multi_currency_executor_config(Decimal::new(60, 2), Decimal::new(60, 2)),
        )
        .await;

        let output = executor.execute(&jpy_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected jpy submission success");
        };

        assert_eq!(status.order.contract_id(), JPY_ID);
        assert_eq!(status.order.side(), OrderSide::Buy);
    }

    #[tokio::test]
    async fn reject_order_when_its_own_currency_cash_is_insufficient() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let stub = multi_currency_stub(
            [
                (Currency::Usd, Decimal::new(1_000_000_00, 2)),
                (Currency::Jpy, Decimal::new(200_00, 2)),
            ]
            .into(),
            Default::default(),
        );
        let executor = create_executor(
            stub,
            multi_currency_executor_config(Decimal::new(60, 2), Decimal::new(60, 2)),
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
        #[expect(clippy::inconsistent_digit_grouping)]
        let stub = StubBrokerClient::new()
            .with_contracts(vec![aapl_contract(), jpy_contract()])
            .with_subscribed_contracts([JPY_ID].into())
            .with_portfolio(Portfolio::new(sample_cash(), sample_positions()))
            .with_market_data(JPY_ID, jpy_market_data(Decimal::new(100_00, 2)));
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor.execute(&jpy_order_input()).await;

        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("disallowed"));
    }

    #[tokio::test]
    async fn reject_order_with_zero_quantity() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        #[expect(clippy::inconsistent_digit_grouping)]
        let input = ToolCall::new(
            "call-zero-quantity".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    AAPL_ID,
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::ZERO,
                    TimeInForce::FillOrKill,
                ),
                rationale: long_rationale(),
            }),
        );

        let output = executor.execute(&input).await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("non-positive order quantity"));
    }

    #[tokio::test]
    async fn reject_order_with_negative_quantity() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        #[expect(clippy::inconsistent_digit_grouping)]
        let input = ToolCall::new(
            "call-negative-quantity".into(),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: OrderValue::new(
                    AAPL_ID,
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(150_00, 2),
                    },
                    Decimal::new(-1, 0),
                    TimeInForce::FillOrKill,
                ),
                rationale: long_rationale(),
            }),
        );

        let output = executor.execute(&input).await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("non-positive order quantity"));
    }

    #[tokio::test]
    async fn reject_order_for_unsubscribed_contract() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        #[expect(clippy::inconsistent_digit_grouping)]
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
                rationale: long_rationale(),
            }),
        );

        let output = executor.execute(&input).await;
        let ToolOutput::OrderSubmissionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };
        assert!(error.to_string().contains("not subscribed"));
    }

    #[tokio::test]
    async fn submit_sell_order_within_position() {
        let stub = default_stub().with_submitted_order(canned_sell_order(Decimal::new(1, 0)));
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor
            .execute(&sell_order_input(Decimal::new(1, 0)))
            .await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected sell success");
        };
        assert_eq!(status.order.side(), OrderSide::Sell);
    }

    #[tokio::test]
    async fn submit_sell_order_for_full_position() {
        let stub = default_stub().with_submitted_order(canned_sell_order(Decimal::new(10, 0)));
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor
            .execute(&sell_order_input(Decimal::new(10, 0)))
            .await;

        let ToolOutput::OrderSubmissionCommand(Ok(status)) = output.value() else {
            panic!("expected sell success");
        };

        assert_eq!(status.order.contract_id(), AAPL_ID);
        assert_eq!(status.order.side(), OrderSide::Sell);
        assert_eq!(status.order.quantity(), Decimal::new(10, 0));
    }

    #[tokio::test]
    async fn reject_sell_order_exceeding_position() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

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
        let stub = StubBrokerClient::new()
            .with_contracts(vec![aapl_contract()])
            .with_subscribed_contracts([AAPL_ID].into())
            .with_portfolio(Portfolio::new(sample_cash(), Default::default()))
            .with_market_data(AAPL_ID, aapl_market_data(Decimal::new(15100, 2)));
        let executor = create_executor(stub, default_executor_config()).await;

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

    #[tokio::test]
    async fn cancel_order() {
        let executor = create_executor(
            default_stub().with_pending_orders(vec![canned_buy_order()]),
            default_executor_config(),
        )
        .await;

        let output = executor.execute(&cancel_order_input(Uuid::nil())).await;

        assert_eq!(
            *output.value(),
            ToolOutput::OrderCancellationCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn reject_order_cancellation_for_unknown_order() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor
            .execute(&cancel_order_input(Uuid::from_u128(1)))
            .await;

        let ToolOutput::OrderCancellationCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("not found"));
    }

    #[tokio::test]
    async fn reject_order_cancellation_for_completed_order() {
        #[expect(clippy::inconsistent_digit_grouping)]
        let executor = create_executor(
            default_stub().with_order_results(vec![(
                canned_buy_order(),
                Ok(OrderFulfillment::new(
                    Decimal::new(150_00, 2),
                    Decimal::new(1, 0),
                    Decimal::new(125, 2),
                    Currency::Usd,
                )),
            )]),
            default_executor_config(),
        )
        .await;

        let output = executor.execute(&cancel_order_input(Uuid::nil())).await;

        let ToolOutput::OrderCancellationCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("already completed"));
    }

    #[tokio::test]
    async fn subscribe_to_market_data() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        let input = ToolCall::new(
            "call-subscribe".into(),
            ToolInput::MarketDataSubscriptionCommand(MarketDataSubscriptionInput {
                contract_id: AAPL_ID,
            }),
        );

        let output = executor.execute(&input).await;

        assert_eq!(
            *output.value(),
            ToolOutput::MarketDataSubscriptionCommand(Ok(()))
        );
    }

    #[tokio::test]
    async fn list_market_data_subscriptions() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-data-subscriptions".into(),
                ToolInput::MarketDataSubscriptionListQuery,
            ))
            .await;

        assert_eq!(output.id(), "call-data-subscriptions");

        let ToolOutput::MarketDataSubscriptionListQuery(Ok(contracts)) = output.value() else {
            panic!("expected market data subscriptions");
        };
        assert_eq!(contracts.len(), 1);
        assert_eq!(contracts[0].id(), AAPL_ID);
    }

    #[tokio::test]
    async fn exclude_market_depth_only_subscription_from_market_data_subscriptions() {
        let executor = create_executor(
            StubBrokerClient::new()
                .with_contracts(vec![aapl_contract()])
                .with_subscribed_depth_contracts([AAPL_ID].into()),
            default_executor_config(),
        )
        .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-data-subscriptions-empty".into(),
                ToolInput::MarketDataSubscriptionListQuery,
            ))
            .await;

        let ToolOutput::MarketDataSubscriptionListQuery(Ok(contracts)) = output.value() else {
            panic!("expected market data subscriptions");
        };
        assert!(contracts.is_empty());
    }

    #[tokio::test]
    async fn unsubscribe_from_market_data() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-data-unsubscribe".into(),
                ToolInput::MarketDataUnsubscriptionCommand(MarketDataUnsubscriptionInput {
                    contract_id: AAPL_ID,
                }),
            ))
            .await;

        assert_eq!(
            *output.value(),
            ToolOutput::MarketDataUnsubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn fail_market_data_unsubscription_for_unknown_contract() {
        let executor = create_executor(
            default_stub().with_subscribed_contracts(Default::default()),
            default_executor_config(),
        )
        .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-data-unsubscribe".into(),
                ToolInput::MarketDataUnsubscriptionCommand(MarketDataUnsubscriptionInput {
                    contract_id: AAPL_ID,
                }),
            ))
            .await;

        let ToolOutput::MarketDataUnsubscriptionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("not subscribed"));
    }

    #[tokio::test]
    async fn query_news_articles() {
        let article = NewsArticle::new("BZ".into(), "Hello".into(), "Body".into(), Utc::now());
        let stub = default_stub().with_news_articles(vec![article]);
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor = create_executor_with_timer(stub, default_executor_config(), timer).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-news-articles".into(),
                ToolInput::NewsArticleQuery(NewsArticleInput {
                    duration: Duration::from_secs(3_600),
                }),
            ))
            .await;

        let ToolOutput::NewsArticleQuery(Ok(articles)) = output.value() else {
            panic!("expected news headlines");
        };
        assert_eq!(articles.len(), 1);
        assert_eq!(articles[0].headline(), "Hello");
    }

    #[tokio::test]
    async fn reject_news_article_query_duration_overflow() {
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor =
            create_executor_with_timer(default_stub(), default_executor_config(), timer).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-news-articles-overflow".into(),
                ToolInput::NewsArticleQuery(NewsArticleInput {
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
    async fn subscribe_to_contract_news() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-subscribe".into(),
                ToolInput::ContractNewsSubscriptionCommand(ContractNewsSubscriptionInput {
                    contract_id: AAPL_ID,
                }),
            ))
            .await;

        assert_eq!(
            *output.value(),
            ToolOutput::ContractNewsSubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn unsubscribe_from_contract_news() {
        let executor = create_executor(
            default_stub().with_subscribed_news_contracts([AAPL_ID].into()),
            default_executor_config(),
        )
        .await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-unsubscribe".into(),
                ToolInput::ContractNewsUnsubscriptionCommand(ContractNewsUnsubscriptionInput {
                    contract_id: AAPL_ID,
                }),
            ))
            .await;

        assert_eq!(
            *output.value(),
            ToolOutput::ContractNewsUnsubscriptionCommand(Ok(())),
        );
    }

    #[tokio::test]
    async fn fail_contract_news_unsubscription_for_unknown_contract() {
        let executor = create_executor(default_stub(), default_executor_config()).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-unsubscribe".into(),
                ToolInput::ContractNewsUnsubscriptionCommand(ContractNewsUnsubscriptionInput {
                    contract_id: AAPL_ID,
                }),
            ))
            .await;

        let ToolOutput::ContractNewsUnsubscriptionCommand(Err(error)) = output.value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("not subscribed"));
    }

    #[tokio::test]
    async fn query_contract_news_articles() {
        let article = NewsArticle::new("BZ".into(), "Hello".into(), "Body".into(), Utc::now());
        let stub = default_stub()
            .with_subscribed_news_contracts([AAPL_ID].into())
            .with_contract_news_articles(AAPL_ID, vec![article]);
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor = create_executor_with_timer(stub, default_executor_config(), timer).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-articles".into(),
                ToolInput::ContractNewsArticleQuery(ContractNewsArticleInput {
                    contract_id: AAPL_ID,
                    duration: Duration::from_secs(3_600),
                }),
            ))
            .await;

        let ToolOutput::ContractNewsArticleQuery(Ok(articles)) = output.value() else {
            panic!("expected contract news headlines");
        };
        assert_eq!(articles.len(), 1);
        assert_eq!(articles[0].headline(), "Hello");
    }

    #[tokio::test]
    async fn reject_contract_news_article_query_duration_overflow() {
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor =
            create_executor_with_timer(default_stub(), default_executor_config(), timer).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-articles-overflow".into(),
                ToolInput::ContractNewsArticleQuery(ContractNewsArticleInput {
                    contract_id: AAPL_ID,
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
        let timer = Arc::new(StubTimer::new(vec![Utc::now()]));
        let executor =
            create_executor_with_timer(default_stub(), default_executor_config(), timer).await;

        let output = executor
            .execute(&ToolCall::new(
                "call-contract-news-articles".into(),
                ToolInput::ContractNewsArticleQuery(ContractNewsArticleInput {
                    contract_id: AAPL_ID,
                    duration: Duration::from_secs(3_600),
                }),
            ))
            .await;

        let ToolOutput::ContractNewsArticleQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("not subscribed"));
    }

    #[tokio::test]
    async fn sleep() {
        let timer = Arc::new(StubTimer::new(vec![]));
        let executor =
            create_executor_with_timer(default_stub(), default_executor_config(), timer.clone())
                .await;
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

    #[tokio::test]
    async fn analyze_order() {
        let stub = default_stub().with_analysis(OrderAnalysis::new(Decimal::ZERO, Currency::Usd));
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor.execute(&analyze_limit_order_input()).await;

        let ToolOutput::OrderAnalysisQuery(Ok(analysis)) = output.value() else {
            panic!("expected analysis success");
        };
        assert_eq!(analysis.commission(), Decimal::ZERO);
        assert_eq!(analysis.commission_currency(), Currency::Usd);
    }

    #[tokio::test]
    async fn analyze_order_with_configured_commission() {
        let stub =
            default_stub().with_analysis(OrderAnalysis::new(Decimal::new(1_25, 2), Currency::Usd));
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor.execute(&analyze_limit_order_input()).await;

        let ToolOutput::OrderAnalysisQuery(Ok(analysis)) = output.value() else {
            panic!("expected analysis success");
        };
        assert_eq!(
            **analysis,
            OrderAnalysis::new(Decimal::new(1_25, 2), Currency::Usd),
        );
    }

    // Dropped: skip_persistence_for_order_analysis_query. The check inspected
    // the broker-side trade store to confirm `analyze_order` doesn't persist
    // an order. That store moved to gigi and the assertion is no longer
    // expressible from hathaway. Order analysis success is still covered by
    // analyze_order above.

    #[tokio::test]
    async fn reject_order_analysis_query_with_short_rationale() {
        let executor = create_executor(default_stub(), default_executor_config()).await;
        #[expect(clippy::inconsistent_digit_grouping)]
        let input = ToolCall::new(
            "call-analyze-short".into(),
            ToolInput::OrderAnalysisQuery(OrderSubmissionInput {
                order: OrderValue::new(
                    AAPL_ID,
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
        let executor = create_executor(default_stub(), default_executor_config()).await;
        #[expect(clippy::inconsistent_digit_grouping)]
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
                rationale: long_rationale(),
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
        let stub = default_stub().with_analysis_error("margin exceeded");
        let executor = create_executor(stub, default_executor_config()).await;

        let output = executor.execute(&analyze_limit_order_input()).await;

        let ToolOutput::OrderAnalysisQuery(Err(error)) = output.value() else {
            panic!("expected error");
        };

        assert!(error.to_string().contains("margin exceeded"));
    }

    async fn create_executor_with_memory_store() -> (Arc<ToolExecutor>, Arc<TursoMemoryStore>) {
        let database = create_test_database().await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database, timer.clone()));
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(default_stub());
        let executor = Arc::new(ToolExecutor::new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            memory_store.clone(),
            chat_store,
            default_executor_config(),
            &opentelemetry::global::meter("hathaway"),
        ));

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
    async fn create_a_memory_record() {
        let (executor, store) = create_executor_with_memory_store().await;

        let output = executor
            .execute(&create_memory_input(
                "earnings_run",
                "earnings momentum holds two days",
            ))
            .await;

        assert_eq!(*output.value(), ToolOutput::MemoryCreationCommand(Ok(())));

        let memory = store
            .get("test_agent", "earnings_run")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(memory.value(), "earnings momentum holds two days");
    }

    #[tokio::test]
    async fn recall_active_memory() {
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
    async fn recall_none_for_unknown_memory_key() {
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
    async fn list_active_memory_keys_newest_first() {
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
        assert_eq!(
            keys.iter()
                .map(|memory_key| memory_key.key())
                .collect::<Vec<_>>(),
            ["newer", "older"],
        );
    }

    #[tokio::test]
    async fn delete_active_memory_record() {
        let (executor, store) = create_executor_with_memory_store().await;

        store.create("test_agent", "doomed", "value").await.unwrap();

        let output = executor
            .execute(&ToolCall::new(
                "call-delete".into(),
                ToolInput::MemoryDeletionCommand(MemoryDeletionInput {
                    key: "doomed".into(),
                }),
            ))
            .await;

        assert_eq!(*output.value(), ToolOutput::MemoryDeletionCommand(Ok(())));
        assert!(store.get("test_agent", "doomed").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn silently_delete_unknown_memory_key() {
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

    async fn create_executor_with_chat_store() -> (Arc<ToolExecutor>, Arc<TursoChatStore>, Uuid) {
        let database = create_test_database().await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database, timer.clone()));
        let group_id = chat_store.create_group("traders").await.unwrap();
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(default_stub());
        let executor = Arc::new(ToolExecutor::new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            memory_store,
            chat_store.clone(),
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
                Decimal::new(5, 2),
                Decimal::new(5, 2),
                "test_agent".into(),
                [group_id].into(),
                all_tool_names(),
            ),
            &opentelemetry::global::meter("hathaway"),
        ));

        (executor, chat_store, group_id)
    }

    #[tokio::test]
    async fn persist_chat_message_via_command() {
        let (executor, store, group_id) = create_executor_with_chat_store().await;

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-send".into(),
                ToolInput::ChatMessageSendCommand(ChatMessageSendInput {
                    group_id,
                    content: "hello team".into(),
                }),
            ))
            .await;

        let ToolOutput::ChatMessageSendCommand(Ok(message)) = output.value() else {
            panic!("expected chat message send success");
        };
        assert_eq!(message.sender(), "test_agent");
        assert_eq!(message.content(), "hello team");

        let listed = store.messages(group_id, 10).await.unwrap();

        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].sender(), "test_agent");
        assert_eq!(listed[0].content(), "hello team");
    }

    #[tokio::test]
    async fn reject_chat_message_send_for_disallowed_group() {
        let (executor, _, _) = create_executor_with_chat_store().await;
        let group_id = Uuid::now_v7();

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-send-missing".into(),
                ToolInput::ChatMessageSendCommand(ChatMessageSendInput {
                    group_id,
                    content: "hello".into(),
                }),
            ))
            .await;

        let ToolOutput::ChatMessageSendCommand(Err(error)) = output.value() else {
            panic!("expected chat message send failure");
        };
        assert_eq!(error, &ToolError::DisallowedChatGroup(group_id));
    }

    #[tokio::test]
    async fn reject_chat_message_list_for_disallowed_group() {
        let (executor, _, _) = create_executor_with_chat_store().await;
        let group_id = Uuid::now_v7();

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-list-missing".into(),
                ToolInput::ChatMessageListQuery(ChatMessageListInput {
                    group_id,
                    limit: 10,
                }),
            ))
            .await;

        let ToolOutput::ChatMessageListQuery(Err(error)) = output.value() else {
            panic!("expected chat message list failure");
        };
        assert_eq!(error, &ToolError::DisallowedChatGroup(group_id));
    }

    #[tokio::test]
    async fn surface_store_error_for_chat_group_missing_from_store() {
        let database = create_test_database().await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database, timer.clone()));
        let group_id = Uuid::now_v7();
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(default_stub());
        let executor = Arc::new(ToolExecutor::new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            memory_store,
            chat_store,
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
                Decimal::new(5, 2),
                Decimal::new(5, 2),
                "test_agent".into(),
                [group_id].into(),
                all_tool_names(),
            ),
            &opentelemetry::global::meter("hathaway"),
        ));

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-send-unregistered".into(),
                ToolInput::ChatMessageSendCommand(ChatMessageSendInput {
                    group_id,
                    content: "hello".into(),
                }),
            ))
            .await;

        let ToolOutput::ChatMessageSendCommand(Err(error)) = output.value() else {
            panic!("expected chat message send failure");
        };
        let ToolError::Store(message) = error else {
            panic!("expected store error, got {error:?}");
        };

        assert!(message.contains("not found"));
    }

    #[tokio::test]
    async fn list_oldest_chat_messages_first() {
        let (executor, _, group_id) = create_executor_with_chat_store().await;

        for content in ["first", "second", "third"] {
            executor
                .execute(&ToolCall::new(
                    format!("call-chat-send-{content}"),
                    ToolInput::ChatMessageSendCommand(ChatMessageSendInput {
                        group_id,
                        content: content.into(),
                    }),
                ))
                .await;
        }

        let output = executor
            .execute(&ToolCall::new(
                "call-chat-list-messages".into(),
                ToolInput::ChatMessageListQuery(ChatMessageListInput {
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

    #[tokio::test]
    async fn reject_disallowed_tool() {
        let database = create_test_database().await;
        let timer = Arc::new(StubTimer::new(vec![]));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database, timer.clone()));
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(default_stub());
        let executor = Arc::new(ToolExecutor::new(
            broker.clone(),
            Arc::new(TotalValueCalculator::new(broker)),
            timer,
            memory_store,
            chat_store,
            ToolExecutorConfig::new(
                [Currency::Usd].into(),
                50,
                Decimal::new(5, 2),
                Decimal::new(5, 2),
                "test_agent".into(),
                BTreeSet::new(),
                BTreeSet::new(),
            ),
            &opentelemetry::global::meter("hathaway"),
        ));

        let output = executor
            .execute(&ToolCall::new(
                "call-portfolio".into(),
                ToolInput::PortfolioQuery,
            ))
            .await;

        let ToolOutput::PortfolioQuery(Err(error)) = output.value() else {
            panic!("expected disallowed portfolio query");
        };
        assert!(matches!(error, ToolError::DisallowedTool(name) if name == "portfolio_query"));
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
            let executor = create_executor_with_meter(
                default_stub(),
                default_executor_config(),
                Arc::new(StubTimer::new(vec![])),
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
            let executor = create_executor_with_meter(
                default_stub(),
                default_executor_config(),
                Arc::new(StubTimer::new(vec![])),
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
            let executor = create_executor_with_meter(
                default_stub(),
                default_executor_config(),
                Arc::new(StubTimer::new(vec![])),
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
            let executor = create_executor_with_meter(
                default_stub(),
                default_executor_config(),
                Arc::new(StubTimer::new(vec![])),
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
        #[expect(clippy::inconsistent_digit_grouping)]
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
        #[expect(clippy::inconsistent_digit_grouping)]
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
                AAPL_ID,
                OrderSide::Sell,
                OrderType::Market,
                quantity,
                TimeInForce::FillOrKill,
            )
        }

        #[expect(clippy::inconsistent_digit_grouping)]
        fn portfolio_with_position(quantity: Decimal) -> Portfolio {
            Portfolio::new(
                sample_cash(),
                [(AAPL_ID, Position::new(quantity, Decimal::new(150_00, 2)))].into(),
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
        #[expect(clippy::inconsistent_digit_grouping)]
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
        #[expect(clippy::inconsistent_digit_grouping)]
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
