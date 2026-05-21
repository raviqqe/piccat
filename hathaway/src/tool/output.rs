//! A tool output.

use super::ToolError;
use crate::{
    ChatMessage, Contract, Currency, MarketData, MarketDataHistory, MarketDepth, Memory,
    NewsArticle, Order, OrderAnalysis, OrderFulfillment, Portfolio,
};
use alloc::collections::BTreeMap;
use rust_decimal::Decimal;
use serde::Serialize;
use uuid::Uuid;

/// A tool output value.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub enum ToolOutput {
    /// A list of chat messages.
    ChatMessageListQuery(Result<Vec<ChatMessage>, ToolError>),
    /// A sent chat message.
    ChatMessageSendCommand(Result<Box<ChatMessage>, ToolError>),
    /// Recent news article headlines scoped to a contract.
    ContractNewsArticleQuery(Result<Vec<NewsArticle>, ToolError>),
    /// A contract news subscription.
    ContractNewsSubscriptionCommand(Result<(), ToolError>),
    /// Contracts.
    ContractSearchQuery(Result<Vec<Contract>, ToolError>),
    /// A contract resolved by ID.
    ContractResolutionQuery(Result<Box<Contract>, ToolError>),
    /// A market data history.
    MarketDataHistoryQuery(Result<Box<MarketDataHistory>, ToolError>),
    /// Market data.
    MarketDataQuery(Result<Box<MarketData>, ToolError>),
    /// A market data subscription.
    MarketDataSubscriptionCommand(Result<(), ToolError>),
    /// A market depth snapshot.
    MarketDepthQuery(Result<Box<MarketDepth>, ToolError>),
    /// A market depth subscription.
    MarketDepthSubscriptionCommand(Result<(), ToolError>),
    /// A market depth unsubscription.
    MarketDepthUnsubscriptionCommand(Result<(), ToolError>),
    /// A memory creation.
    MemoryCreationCommand(Result<(), ToolError>),
    /// A memory deletion.
    MemoryDeletionCommand(Result<(), ToolError>),
    /// A list of memory keys.
    MemoryKeyListQuery(Result<Vec<String>, ToolError>),
    /// A recalled memory.
    MemoryRecallQuery(Result<Option<Box<Memory>>, ToolError>),
    /// Recent news article headlines.
    NewsArticleQuery(Result<Vec<NewsArticle>, ToolError>),
    /// An order analysis.
    OrderAnalysisQuery(Result<Box<OrderAnalysis>, ToolError>),
    /// An order cancellation.
    OrderCancellationCommand(Result<(), ToolError>),
    /// An order result list.
    OrderResultListQuery(Result<Vec<OrderResultOutput>, ToolError>),
    /// An order result.
    OrderResultQuery(Result<Box<OrderResultOutput>, ToolError>),
    /// An order submission.
    OrderSubmissionCommand(Result<Box<OrderResultOutput>, ToolError>),
    /// A portfolio.
    PortfolioQuery(Result<Box<Portfolio>, ToolError>),
    /// A sleep.
    SleepCommand(Result<(), ToolError>),
    /// A sub-agent message.
    SubAgentMessageCommand(Result<(), ToolError>),
    /// A sub-agent start.
    SubAgentStartCommand(Result<SubAgentStartOutput, ToolError>),
    /// A sub-agent stop.
    SubAgentStopCommand(Result<(), ToolError>),
    /// Total values per currency.
    TotalValueQuery(Result<BTreeMap<Currency, Decimal>, ToolError>),
}

impl ToolOutput {
    /// Returns an error if the output is an error.
    pub const fn error(&self) -> Option<&ToolError> {
        match self {
            Self::ChatMessageListQuery(Err(error))
            | Self::ChatMessageSendCommand(Err(error))
            | Self::ContractNewsArticleQuery(Err(error))
            | Self::ContractNewsSubscriptionCommand(Err(error))
            | Self::ContractSearchQuery(Err(error))
            | Self::ContractResolutionQuery(Err(error))
            | Self::MarketDataHistoryQuery(Err(error))
            | Self::MarketDataQuery(Err(error))
            | Self::MarketDataSubscriptionCommand(Err(error))
            | Self::MarketDepthQuery(Err(error))
            | Self::MarketDepthSubscriptionCommand(Err(error))
            | Self::MarketDepthUnsubscriptionCommand(Err(error))
            | Self::MemoryCreationCommand(Err(error))
            | Self::MemoryDeletionCommand(Err(error))
            | Self::MemoryKeyListQuery(Err(error))
            | Self::MemoryRecallQuery(Err(error))
            | Self::NewsArticleQuery(Err(error))
            | Self::OrderAnalysisQuery(Err(error))
            | Self::OrderCancellationCommand(Err(error))
            | Self::OrderResultListQuery(Err(error))
            | Self::OrderResultQuery(Err(error))
            | Self::OrderSubmissionCommand(Err(error))
            | Self::PortfolioQuery(Err(error))
            | Self::SleepCommand(Err(error))
            | Self::SubAgentMessageCommand(Err(error))
            | Self::SubAgentStartCommand(Err(error))
            | Self::SubAgentStopCommand(Err(error))
            | Self::TotalValueQuery(Err(error)) => Some(error),
            Self::ChatMessageListQuery(Ok(_))
            | Self::ChatMessageSendCommand(Ok(_))
            | Self::ContractNewsArticleQuery(Ok(_))
            | Self::ContractNewsSubscriptionCommand(Ok(_))
            | Self::ContractSearchQuery(Ok(_))
            | Self::ContractResolutionQuery(Ok(_))
            | Self::MarketDataHistoryQuery(Ok(_))
            | Self::MarketDataQuery(Ok(_))
            | Self::MarketDataSubscriptionCommand(Ok(_))
            | Self::MarketDepthQuery(Ok(_))
            | Self::MarketDepthSubscriptionCommand(Ok(_))
            | Self::MarketDepthUnsubscriptionCommand(Ok(_))
            | Self::MemoryCreationCommand(Ok(_))
            | Self::MemoryDeletionCommand(Ok(_))
            | Self::MemoryKeyListQuery(Ok(_))
            | Self::MemoryRecallQuery(Ok(_))
            | Self::NewsArticleQuery(Ok(_))
            | Self::OrderAnalysisQuery(Ok(_))
            | Self::OrderCancellationCommand(Ok(_))
            | Self::OrderResultListQuery(Ok(_))
            | Self::OrderResultQuery(Ok(_))
            | Self::OrderSubmissionCommand(Ok(_))
            | Self::PortfolioQuery(Ok(_))
            | Self::SleepCommand(Ok(_))
            | Self::SubAgentMessageCommand(Ok(_))
            | Self::SubAgentStartCommand(Ok(_))
            | Self::SubAgentStopCommand(Ok(_))
            | Self::TotalValueQuery(Ok(_)) => None,
        }
    }
}

/// An order result output.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct OrderResultOutput {
    /// The order.
    pub order: Order,
    /// The fulfillment on success, an error message on failure, or `None`
    /// while still pending.
    pub result: Option<Result<OrderFulfillment, String>>,
}

/// A sub-agent start output.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct SubAgentStartOutput {
    /// A sub-agent ID.
    pub agent_id: Uuid,
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
