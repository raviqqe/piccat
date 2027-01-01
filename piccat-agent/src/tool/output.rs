//! A tool output.

use super::{ToolError, ToolInput};
use crate::{ChatMessage, Memory, MemoryKey};
use alloc::collections::BTreeMap;
use piccat_core::{
    Bar, Contract, Currency, MarketData, MarketDataHistory, MarketDepth, NewsArticle, Order,
    OrderAnalysis, OrderFulfillment, Portfolio,
};
use rust_decimal::Decimal;
use serde::Serialize;

/// A tool output value.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub enum ToolOutput {
    /// A list of bars.
    BarListQuery(Result<Vec<Bar>, ToolError>),
    /// A list of chat messages.
    ChatMessageListQuery(Result<Vec<ChatMessage>, ToolError>),
    /// A sent chat message.
    ChatMessageSendCommand(Result<Box<ChatMessage>, ToolError>),
    /// Recent news article headlines scoped to a contract.
    ContractNewsArticleQuery(Result<Vec<NewsArticle>, ToolError>),
    /// A contract news subscription.
    ContractNewsSubscriptionCommand(Result<(), ToolError>),
    /// A contract news unsubscription.
    ContractNewsUnsubscriptionCommand(Result<(), ToolError>),
    /// Contracts.
    ContractSearchQuery(Result<Vec<Contract>, ToolError>),
    /// A contract resolved by ID.
    ContractResolutionQuery(Result<Box<Contract>, ToolError>),
    /// The latest bar.
    LatestBarQuery(Result<Option<Box<Bar>>, ToolError>),
    /// A market data history.
    MarketDataHistoryQuery(Result<Box<MarketDataHistory>, ToolError>),
    /// Market data.
    MarketDataQuery(Result<Box<MarketData>, ToolError>),
    /// A market data subscription.
    MarketDataSubscriptionCommand(Result<(), ToolError>),
    /// Contracts subscribed to market data.
    MarketDataSubscriptionListQuery(Result<Vec<Contract>, ToolError>),
    /// A market data unsubscription.
    MarketDataUnsubscriptionCommand(Result<(), ToolError>),
    /// A market depth snapshot.
    MarketDepthQuery(Result<Box<MarketDepth>, ToolError>),
    /// A market depth subscription.
    MarketDepthSubscriptionCommand(Result<(), ToolError>),
    /// Contracts subscribed to market depth.
    MarketDepthSubscriptionListQuery(Result<Vec<Contract>, ToolError>),
    /// A market depth unsubscription.
    MarketDepthUnsubscriptionCommand(Result<(), ToolError>),
    /// A memory creation.
    MemoryCreationCommand(Result<(), ToolError>),
    /// A memory deletion.
    MemoryDeletionCommand(Result<(), ToolError>),
    /// A list of memory keys.
    MemoryKeyListQuery(Result<Vec<MemoryKey>, ToolError>),
    /// A recalled memory.
    MemoryRecallQuery(Result<Option<Box<Memory>>, ToolError>),
    /// Recent news article headlines.
    NewsArticleQuery(Result<Vec<NewsArticle>, ToolError>),
    /// An order analysis.
    OrderAnalysisQuery(Result<Box<OrderAnalysis>, ToolError>),
    /// An order cancellation.
    OrderCancellationCommand(Result<(), ToolError>),
    /// An order outcome list.
    OrderOutcomeListQuery(Result<Vec<OrderOutcomeOutput>, ToolError>),
    /// An order outcome.
    OrderOutcomeQuery(Result<Box<OrderOutcomeOutput>, ToolError>),
    /// An order submission.
    OrderSubmissionCommand(Result<Box<OrderOutcomeOutput>, ToolError>),
    /// A portfolio.
    PortfolioQuery(Result<Box<Portfolio>, ToolError>),
    /// A sleep.
    SleepCommand(Result<(), ToolError>),
    /// Total values per currency.
    TotalValueQuery(Result<BTreeMap<Currency, Decimal>, ToolError>),
}

impl ToolOutput {
    /// Returns a name.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::BarListQuery(_) => "bar_list_query",
            Self::ChatMessageListQuery(_) => "chat_message_list_query",
            Self::ChatMessageSendCommand(_) => "chat_message_send_command",
            Self::ContractNewsArticleQuery(_) => "contract_news_article_query",
            Self::ContractNewsSubscriptionCommand(_) => "contract_news_subscription_command",
            Self::ContractNewsUnsubscriptionCommand(_) => "contract_news_unsubscription_command",
            Self::ContractSearchQuery(_) => "contract_search_query",
            Self::ContractResolutionQuery(_) => "contract_resolution_query",
            Self::LatestBarQuery(_) => "latest_bar_query",
            Self::MarketDataHistoryQuery(_) => "market_data_history_query",
            Self::MarketDataQuery(_) => "market_data_query",
            Self::MarketDataSubscriptionCommand(_) => "market_data_subscription_command",
            Self::MarketDataSubscriptionListQuery(_) => "market_data_subscription_list_query",
            Self::MarketDataUnsubscriptionCommand(_) => "market_data_unsubscription_command",
            Self::MarketDepthQuery(_) => "market_depth_query",
            Self::MarketDepthSubscriptionCommand(_) => "market_depth_subscription_command",
            Self::MarketDepthSubscriptionListQuery(_) => "market_depth_subscription_list_query",
            Self::MarketDepthUnsubscriptionCommand(_) => "market_depth_unsubscription_command",
            Self::MemoryCreationCommand(_) => "memory_creation_command",
            Self::MemoryDeletionCommand(_) => "memory_deletion_command",
            Self::MemoryKeyListQuery(_) => "memory_key_list_query",
            Self::MemoryRecallQuery(_) => "memory_recall_query",
            Self::NewsArticleQuery(_) => "news_article_query",
            Self::OrderAnalysisQuery(_) => "order_analysis_query",
            Self::OrderCancellationCommand(_) => "order_cancellation_command",
            Self::OrderOutcomeListQuery(_) => "order_outcome_list_query",
            Self::OrderOutcomeQuery(_) => "order_outcome_query",
            Self::OrderSubmissionCommand(_) => "order_submission_command",
            Self::PortfolioQuery(_) => "portfolio_query",
            Self::SleepCommand(_) => "sleep_command",
            Self::TotalValueQuery(_) => "total_value_query",
        }
    }

    /// Creates an error.
    pub const fn with_error(input: &ToolInput, error: ToolError) -> Self {
        match input {
            ToolInput::BarListQuery(_) => Self::BarListQuery(Err(error)),
            ToolInput::ChatMessageListQuery(_) => Self::ChatMessageListQuery(Err(error)),
            ToolInput::ChatMessageSendCommand(_) => Self::ChatMessageSendCommand(Err(error)),
            ToolInput::ContractNewsArticleQuery(_) => Self::ContractNewsArticleQuery(Err(error)),
            ToolInput::ContractNewsSubscriptionCommand(_) => {
                Self::ContractNewsSubscriptionCommand(Err(error))
            }
            ToolInput::ContractNewsUnsubscriptionCommand(_) => {
                Self::ContractNewsUnsubscriptionCommand(Err(error))
            }
            ToolInput::ContractSearchQuery(_) => Self::ContractSearchQuery(Err(error)),
            ToolInput::ContractResolutionQuery(_) => Self::ContractResolutionQuery(Err(error)),
            ToolInput::LatestBarQuery(_) => Self::LatestBarQuery(Err(error)),
            ToolInput::MarketDataHistoryQuery(_) => Self::MarketDataHistoryQuery(Err(error)),
            ToolInput::MarketDataQuery(_) => Self::MarketDataQuery(Err(error)),
            ToolInput::MarketDataSubscriptionCommand(_) => {
                Self::MarketDataSubscriptionCommand(Err(error))
            }
            ToolInput::MarketDataSubscriptionListQuery => {
                Self::MarketDataSubscriptionListQuery(Err(error))
            }
            ToolInput::MarketDataUnsubscriptionCommand(_) => {
                Self::MarketDataUnsubscriptionCommand(Err(error))
            }
            ToolInput::MarketDepthQuery(_) => Self::MarketDepthQuery(Err(error)),
            ToolInput::MarketDepthSubscriptionCommand(_) => {
                Self::MarketDepthSubscriptionCommand(Err(error))
            }
            ToolInput::MarketDepthSubscriptionListQuery => {
                Self::MarketDepthSubscriptionListQuery(Err(error))
            }
            ToolInput::MarketDepthUnsubscriptionCommand(_) => {
                Self::MarketDepthUnsubscriptionCommand(Err(error))
            }
            ToolInput::MemoryCreationCommand(_) => Self::MemoryCreationCommand(Err(error)),
            ToolInput::MemoryDeletionCommand(_) => Self::MemoryDeletionCommand(Err(error)),
            ToolInput::MemoryKeyListQuery => Self::MemoryKeyListQuery(Err(error)),
            ToolInput::MemoryRecallQuery(_) => Self::MemoryRecallQuery(Err(error)),
            ToolInput::NewsArticleQuery(_) => Self::NewsArticleQuery(Err(error)),
            ToolInput::OrderAnalysisQuery(_) => Self::OrderAnalysisQuery(Err(error)),
            ToolInput::OrderCancellationCommand(_) => Self::OrderCancellationCommand(Err(error)),
            ToolInput::OrderOutcomeListQuery(_) => Self::OrderOutcomeListQuery(Err(error)),
            ToolInput::OrderOutcomeQuery(_) => Self::OrderOutcomeQuery(Err(error)),
            ToolInput::OrderSubmissionCommand(_) => Self::OrderSubmissionCommand(Err(error)),
            ToolInput::PortfolioQuery => Self::PortfolioQuery(Err(error)),
            ToolInput::SleepCommand(_) => Self::SleepCommand(Err(error)),
            ToolInput::TotalValueQuery => Self::TotalValueQuery(Err(error)),
        }
    }

    /// Returns an error if the output is an error.
    pub const fn error(&self) -> Option<&ToolError> {
        match self {
            Self::BarListQuery(Err(error))
            | Self::ChatMessageListQuery(Err(error))
            | Self::ChatMessageSendCommand(Err(error))
            | Self::ContractNewsArticleQuery(Err(error))
            | Self::ContractNewsSubscriptionCommand(Err(error))
            | Self::ContractNewsUnsubscriptionCommand(Err(error))
            | Self::ContractSearchQuery(Err(error))
            | Self::ContractResolutionQuery(Err(error))
            | Self::LatestBarQuery(Err(error))
            | Self::MarketDataHistoryQuery(Err(error))
            | Self::MarketDataQuery(Err(error))
            | Self::MarketDataSubscriptionCommand(Err(error))
            | Self::MarketDataSubscriptionListQuery(Err(error))
            | Self::MarketDataUnsubscriptionCommand(Err(error))
            | Self::MarketDepthQuery(Err(error))
            | Self::MarketDepthSubscriptionCommand(Err(error))
            | Self::MarketDepthSubscriptionListQuery(Err(error))
            | Self::MarketDepthUnsubscriptionCommand(Err(error))
            | Self::MemoryCreationCommand(Err(error))
            | Self::MemoryDeletionCommand(Err(error))
            | Self::MemoryKeyListQuery(Err(error))
            | Self::MemoryRecallQuery(Err(error))
            | Self::NewsArticleQuery(Err(error))
            | Self::OrderAnalysisQuery(Err(error))
            | Self::OrderCancellationCommand(Err(error))
            | Self::OrderOutcomeListQuery(Err(error))
            | Self::OrderOutcomeQuery(Err(error))
            | Self::OrderSubmissionCommand(Err(error))
            | Self::PortfolioQuery(Err(error))
            | Self::SleepCommand(Err(error))
            | Self::TotalValueQuery(Err(error)) => Some(error),
            Self::BarListQuery(Ok(_))
            | Self::ChatMessageListQuery(Ok(_))
            | Self::ChatMessageSendCommand(Ok(_))
            | Self::ContractNewsArticleQuery(Ok(_))
            | Self::ContractNewsSubscriptionCommand(Ok(_))
            | Self::ContractNewsUnsubscriptionCommand(Ok(_))
            | Self::ContractSearchQuery(Ok(_))
            | Self::ContractResolutionQuery(Ok(_))
            | Self::LatestBarQuery(Ok(_))
            | Self::MarketDataHistoryQuery(Ok(_))
            | Self::MarketDataQuery(Ok(_))
            | Self::MarketDataSubscriptionCommand(Ok(_))
            | Self::MarketDataSubscriptionListQuery(Ok(_))
            | Self::MarketDataUnsubscriptionCommand(Ok(_))
            | Self::MarketDepthQuery(Ok(_))
            | Self::MarketDepthSubscriptionCommand(Ok(_))
            | Self::MarketDepthSubscriptionListQuery(Ok(_))
            | Self::MarketDepthUnsubscriptionCommand(Ok(_))
            | Self::MemoryCreationCommand(Ok(_))
            | Self::MemoryDeletionCommand(Ok(_))
            | Self::MemoryKeyListQuery(Ok(_))
            | Self::MemoryRecallQuery(Ok(_))
            | Self::NewsArticleQuery(Ok(_))
            | Self::OrderAnalysisQuery(Ok(_))
            | Self::OrderCancellationCommand(Ok(_))
            | Self::OrderOutcomeListQuery(Ok(_))
            | Self::OrderOutcomeQuery(Ok(_))
            | Self::OrderSubmissionCommand(Ok(_))
            | Self::PortfolioQuery(Ok(_))
            | Self::SleepCommand(Ok(_))
            | Self::TotalValueQuery(Ok(_)) => None,
        }
    }
}

/// An order outcome output.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct OrderOutcomeOutput {
    /// The order.
    pub order: Order,
    /// The fulfillment on success, an error message on failure, or `None`
    /// while still pending.
    pub outcome: Option<Result<OrderFulfillment, String>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool::{
        BarListInput, ChatMessageListInput, ChatMessageSendInput, ContractNewsArticleInput,
        ContractNewsSubscriptionInput, ContractNewsUnsubscriptionInput, ContractResolutionInput,
        ContractSearchInput, LatestBarInput, MarketDataHistoryInput, MarketDataInput,
        MarketDataSubscriptionInput, MarketDataUnsubscriptionInput, MarketDepthInput,
        MarketDepthSubscriptionInput, MarketDepthUnsubscriptionInput, MemoryCreationInput,
        MemoryDeletionInput, MemoryRecallInput, NewsArticleInput, OrderCancellationInput,
        OrderOutcomeInput, OrderOutcomeListInput, OrderSubmissionInput, SleepInput, tool_names,
    };
    use alloc::collections::BTreeSet;
    use core::time::Duration;
    use piccat_core::{BarInterval, ContractId, OrderSide, OrderType, OrderValue, TimeInForce};
    use uuid::Uuid;

    fn sample_order() -> OrderValue {
        OrderValue::new(
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::ONE,
            TimeInForce::FillOrKill,
        )
    }

    fn sample_inputs() -> Vec<ToolInput> {
        vec![
            ToolInput::BarListQuery(BarListInput {
                contract_id: ContractId::new(1),
                interval: BarInterval::Minute,
                duration: Duration::ZERO,
            }),
            ToolInput::ChatMessageListQuery(ChatMessageListInput {
                group_id: Uuid::nil(),
                limit: 1,
            }),
            ToolInput::ChatMessageSendCommand(ChatMessageSendInput {
                group_id: Uuid::nil(),
                content: "x".into(),
            }),
            ToolInput::ContractNewsArticleQuery(ContractNewsArticleInput {
                contract_id: ContractId::new(1),
                duration: Duration::ZERO,
            }),
            ToolInput::ContractNewsSubscriptionCommand(ContractNewsSubscriptionInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::ContractNewsUnsubscriptionCommand(ContractNewsUnsubscriptionInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::ContractSearchQuery(ContractSearchInput {
                symbol: "x".into(),
                currency: Currency::Usd,
            }),
            ToolInput::ContractResolutionQuery(ContractResolutionInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::LatestBarQuery(LatestBarInput {
                contract_id: ContractId::new(1),
                interval: BarInterval::Minute,
            }),
            ToolInput::MarketDataHistoryQuery(MarketDataHistoryInput {
                contract_id: ContractId::new(1),
                duration: Duration::ZERO,
                price_tick_types: BTreeSet::new(),
                size_tick_types: BTreeSet::new(),
            }),
            ToolInput::MarketDataQuery(MarketDataInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::MarketDataSubscriptionCommand(MarketDataSubscriptionInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::MarketDataSubscriptionListQuery,
            ToolInput::MarketDataUnsubscriptionCommand(MarketDataUnsubscriptionInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::MarketDepthQuery(MarketDepthInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::MarketDepthSubscriptionListQuery,
            ToolInput::MarketDepthUnsubscriptionCommand(MarketDepthUnsubscriptionInput {
                contract_id: ContractId::new(1),
            }),
            ToolInput::MemoryCreationCommand(MemoryCreationInput {
                key: "x".into(),
                value: "y".into(),
            }),
            ToolInput::MemoryDeletionCommand(MemoryDeletionInput { key: "x".into() }),
            ToolInput::MemoryKeyListQuery,
            ToolInput::MemoryRecallQuery(MemoryRecallInput { key: "x".into() }),
            ToolInput::NewsArticleQuery(NewsArticleInput {
                duration: Duration::ZERO,
            }),
            ToolInput::OrderAnalysisQuery(OrderSubmissionInput {
                order: sample_order(),
                rationale: "x".into(),
            }),
            ToolInput::OrderCancellationCommand(OrderCancellationInput {
                order_id: Uuid::nil(),
            }),
            ToolInput::OrderOutcomeListQuery(OrderOutcomeListInput {
                duration: Duration::ZERO,
            }),
            ToolInput::OrderOutcomeQuery(OrderOutcomeInput {
                order_id: Uuid::nil(),
            }),
            ToolInput::OrderSubmissionCommand(OrderSubmissionInput {
                order: sample_order(),
                rationale: "x".into(),
            }),
            ToolInput::PortfolioQuery,
            ToolInput::SleepCommand(SleepInput {
                duration: Duration::ZERO,
            }),
            ToolInput::TotalValueQuery,
        ]
    }

    #[test]
    fn return_error_on_failure() {
        assert_eq!(
            ToolOutput::SleepCommand(Err(ToolError::Execution("fail".into()))).error(),
            Some(&ToolError::Execution("fail".into())),
        );
    }

    #[test]
    fn return_none_on_success() {
        assert_eq!(ToolOutput::SleepCommand(Ok(())).error(), None);
    }

    #[test]
    fn route_with_error_to_matching_variant() {
        for input in sample_inputs() {
            let output = ToolOutput::with_error(&input, ToolError::Execution("e".into()));

            assert_eq!(
                output.name(),
                input.name(),
                "with_error routed {} to {}",
                input.name(),
                output.name(),
            );
        }
    }

    #[test]
    fn cover_every_tool_in_sample_inputs() {
        assert_eq!(sample_inputs().len(), tool_names().len());
    }
}
