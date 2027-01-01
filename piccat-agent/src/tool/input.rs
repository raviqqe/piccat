//! A tool input.

use alloc::collections::BTreeSet;
use core::time::Duration;
use piccat_core::{BarInterval, ContractId, Currency, OrderValue, TickType};
use schemars::JsonSchema;
use serde::Deserialize;
use uuid::Uuid;

/// A tool input value.
#[derive(Debug, Eq, PartialEq)]
pub enum ToolInput {
    /// Lists bars for a contract within a recent time window.
    BarListQuery(BarListInput),
    /// Lists chat messages in a chat group.
    ChatMessageListQuery(ChatMessageListInput),
    /// Sends a chat message into a chat group.
    ChatMessageSendCommand(ChatMessageSendInput),
    /// Queries the news headlines for a contract within a recent look-back
    /// window.
    ContractNewsArticleQuery(ContractNewsArticleInput),
    /// Subscribes to news for a single contract from every provider the
    /// account is entitled to.
    ContractNewsSubscriptionCommand(ContractNewsSubscriptionInput),
    /// Unsubscribes from news for a contract.
    ContractNewsUnsubscriptionCommand(ContractNewsUnsubscriptionInput),
    /// Searches contracts by a symbol and a currency.
    ContractSearchQuery(ContractSearchInput),
    /// Queries a contract by an ID.
    ContractResolutionQuery(ContractResolutionInput),
    /// Queries the latest bar for a contract.
    LatestBarQuery(LatestBarInput),
    /// Queries market data history for a contract within a recent time window.
    MarketDataHistoryQuery(MarketDataHistoryInput),
    /// Queries market data for a contract.
    MarketDataQuery(MarketDataInput),
    /// Subscribes to market data for a contract.
    MarketDataSubscriptionCommand(MarketDataSubscriptionInput),
    /// Lists contracts subscribed to market data.
    MarketDataSubscriptionListQuery,
    /// Unsubscribes from market data for a contract.
    MarketDataUnsubscriptionCommand(MarketDataUnsubscriptionInput),
    /// Queries the latest market depth snapshot for a contract.
    MarketDepthQuery(MarketDepthInput),
    /// Subscribes to market depth updates for a contract.
    MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput),
    /// Lists contracts subscribed to market depth.
    MarketDepthSubscriptionListQuery,
    /// Unsubscribes from market depth updates for a contract.
    MarketDepthUnsubscriptionCommand(MarketDepthUnsubscriptionInput),
    /// Creates or replaces a memory.
    MemoryCreationCommand(MemoryCreationInput),
    /// Deletes a memory.
    MemoryDeletionCommand(MemoryDeletionInput),
    /// Lists memory keys.
    MemoryKeyListQuery,
    /// Recalls a memory by key.
    MemoryRecallQuery(MemoryRecallInput),
    /// Queries the news headlines from the broad tape within a recent
    /// look-back window.
    NewsArticleQuery(NewsArticleInput),
    /// Analyzes a trade order without submitting it to the broker.
    OrderAnalysisQuery(OrderSubmissionInput),
    /// Cancels a previously submitted trade order.
    OrderCancellationCommand(OrderCancellationInput),
    /// Queries order outcomes within a recent time window.
    OrderOutcomeListQuery(OrderOutcomeListInput),
    /// Queries the outcome of an order.
    OrderOutcomeQuery(OrderOutcomeInput),
    /// Submits a trade order.
    OrderSubmissionCommand(OrderSubmissionInput),
    /// Queries the current portfolio.
    PortfolioQuery,
    /// Sleeps.
    SleepCommand(SleepInput),
    /// Queries total values per currency at the latest market prices.
    TotalValueQuery,
}

impl ToolInput {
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
            Self::MarketDataSubscriptionListQuery => "market_data_subscription_list_query",
            Self::MarketDataUnsubscriptionCommand(_) => "market_data_unsubscription_command",
            Self::MarketDepthQuery(_) => "market_depth_query",
            Self::MarketDepthSubscriptionCommand(_) => "market_depth_subscription_command",
            Self::MarketDepthSubscriptionListQuery => "market_depth_subscription_list_query",
            Self::MarketDepthUnsubscriptionCommand(_) => "market_depth_unsubscription_command",
            Self::MemoryCreationCommand(_) => "memory_creation_command",
            Self::MemoryDeletionCommand(_) => "memory_deletion_command",
            Self::MemoryKeyListQuery => "memory_key_list_query",
            Self::MemoryRecallQuery(_) => "memory_recall_query",
            Self::NewsArticleQuery(_) => "news_article_query",
            Self::OrderAnalysisQuery(_) => "order_analysis_query",
            Self::OrderCancellationCommand(_) => "order_cancellation_command",
            Self::OrderOutcomeListQuery(_) => "order_outcome_list_query",
            Self::OrderOutcomeQuery(_) => "order_outcome_query",
            Self::OrderSubmissionCommand(_) => "order_submission_command",
            Self::PortfolioQuery => "portfolio_query",
            Self::SleepCommand(_) => "sleep_command",
            Self::TotalValueQuery => "total_value_query",
        }
    }
}

/// A bar list input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct BarListInput {
    /// A contract ID to fetch bars for.
    pub contract_id: ContractId,
    /// A bar interval.
    pub interval: BarInterval,
    /// A look-back window measured from the current time.
    pub duration: Duration,
}

/// A chat message list input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ChatMessageListInput {
    /// A UUID of a chat group.
    pub group_id: Uuid,
    /// A maximum number of messages to return.
    pub limit: usize,
}

/// A chat message send input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ChatMessageSendInput {
    /// A UUID of a chat group.
    pub group_id: Uuid,
    /// A message content.
    pub content: String,
}

/// A contract news article input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ContractNewsArticleInput {
    /// A contract ID to fetch news headlines for.
    pub contract_id: ContractId,
    /// A look-back window measured from the current time.
    pub duration: Duration,
}

/// A news article input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct NewsArticleInput {
    /// A look-back window measured from the current time.
    pub duration: Duration,
}

/// A contract news subscription input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ContractNewsSubscriptionInput {
    /// A contract ID to subscribe to news for.
    pub contract_id: ContractId,
}

/// A contract news unsubscription input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ContractNewsUnsubscriptionInput {
    /// A contract ID to unsubscribe from news for.
    pub contract_id: ContractId,
}

/// A contract search input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ContractSearchInput {
    /// A symbol.
    pub symbol: String,
    /// A currency.
    pub currency: Currency,
}

/// A contract resolution input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ContractResolutionInput {
    /// A contract ID to resolve.
    pub contract_id: ContractId,
}

/// A latest bar input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct LatestBarInput {
    /// A contract ID to fetch the latest bar for.
    pub contract_id: ContractId,
    /// A bar interval.
    pub interval: BarInterval,
}

/// A market data history input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDataHistoryInput {
    /// A contract ID to fetch market data history for.
    pub contract_id: ContractId,
    /// A look-back window measured from the current time.
    pub duration: Duration,
    /// Tick types to include as price ticks in the output.
    pub price_tick_types: BTreeSet<TickType>,
    /// Tick types to include as size ticks in the output.
    pub size_tick_types: BTreeSet<TickType>,
}

/// A market data input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDataInput {
    /// A contract ID to fetch market data for.
    pub contract_id: ContractId,
}

/// A market data subscription input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDataSubscriptionInput {
    /// A contract ID to subscribe to market data for.
    pub contract_id: ContractId,
}

/// A market data unsubscription input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDataUnsubscriptionInput {
    /// A contract ID to unsubscribe from market data for.
    pub contract_id: ContractId,
}

/// A market depth input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDepthInput {
    /// A contract ID to fetch the order book for.
    pub contract_id: ContractId,
}

/// A market depth subscription input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDepthSubscriptionInput {
    /// A contract ID to subscribe to market depth updates for.
    pub contract_id: ContractId,
}

/// A market depth unsubscription input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDepthUnsubscriptionInput {
    /// A contract ID to unsubscribe from market depth updates for.
    pub contract_id: ContractId,
}

/// An order cancellation input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderCancellationInput {
    /// A UUID of an order to cancel.
    pub order_id: Uuid,
}

/// An order outcome list input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderOutcomeListInput {
    /// A look-back window measured from the current time.
    pub duration: Duration,
}

/// An order outcome input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderOutcomeInput {
    /// A UUID of a previously submitted order.
    pub order_id: Uuid,
}

/// An order submission input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderSubmissionInput {
    /// An order to submit.
    pub order: OrderValue,
    /// A 2-4 sentence rationale for this trade.
    pub rationale: String,
}

/// A sleep input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct SleepInput {
    /// A duration to sleep.
    pub duration: Duration,
}

/// A memory creation input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MemoryCreationInput {
    /// The key that identifies the memory.
    pub key: String,
    /// The value of the memory.
    pub value: String,
}

/// A memory deletion input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MemoryDeletionInput {
    /// The key of a memory to delete.
    pub key: String,
}

/// A memory recall input.
#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MemoryRecallInput {
    /// The key of the memory to recall.
    pub key: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use piccat_core::{OrderType, TimeInForce};

    #[test]
    fn deserialize_submit_order_market() {
        let input: OrderSubmissionInput = serde_json::from_str(
            r#"{"order": {"contract_id": 1, "side": "buy", "type": "market", "quantity": "10", "time_in_force": "fill_or_kill"}, "rationale": "test rationale that is long enough"}"#,
        )
        .unwrap();

        assert_eq!(input.order.contract_id(), ContractId::new(1));
        assert!(matches!(input.order.r#type(), OrderType::Market));
        assert_eq!(input.order.time_in_force(), TimeInForce::FillOrKill);
    }

    #[test]
    fn deserialize_submit_order_limit() {
        let input: OrderSubmissionInput = serde_json::from_str(
            r#"{"order": {"contract_id": 1, "side": "sell", "type": {"limit": {"price": "150.00"}}, "quantity": "5", "time_in_force": "day"}, "rationale": "test rationale that is long enough"}"#,
        )
        .unwrap();

        assert!(matches!(input.order.r#type(), OrderType::Limit { .. }));
        assert_eq!(input.order.time_in_force(), TimeInForce::Day);
    }

    #[test]
    fn query_tool_name() {
        assert_eq!(
            ToolInput::BarListQuery(BarListInput {
                contract_id: ContractId::new(1),
                interval: BarInterval::Minute,
                duration: Duration::ZERO,
            })
            .name(),
            "bar_list_query",
        );
        assert_eq!(
            ToolInput::LatestBarQuery(LatestBarInput {
                contract_id: ContractId::new(1),
                interval: BarInterval::Minute,
            })
            .name(),
            "latest_bar_query",
        );
        assert_eq!(
            ToolInput::ChatMessageListQuery(ChatMessageListInput {
                group_id: Uuid::nil(),
                limit: 0,
            })
            .name(),
            "chat_message_list_query",
        );
        assert_eq!(
            ToolInput::ChatMessageSendCommand(ChatMessageSendInput {
                group_id: Uuid::nil(),
                content: "hello".into(),
            })
            .name(),
            "chat_message_send_command",
        );
        assert_eq!(
            ToolInput::ContractNewsArticleQuery(ContractNewsArticleInput {
                contract_id: ContractId::new(1),
                duration: Duration::ZERO,
            })
            .name(),
            "contract_news_article_query",
        );
        assert_eq!(
            ToolInput::NewsArticleQuery(NewsArticleInput {
                duration: Duration::ZERO,
            })
            .name(),
            "news_article_query",
        );
        assert_eq!(
            ToolInput::ContractNewsSubscriptionCommand(ContractNewsSubscriptionInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "contract_news_subscription_command",
        );
        assert_eq!(
            ToolInput::ContractNewsUnsubscriptionCommand(ContractNewsUnsubscriptionInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "contract_news_unsubscription_command",
        );
        assert_eq!(ToolInput::PortfolioQuery.name(), "portfolio_query");
        assert_eq!(ToolInput::TotalValueQuery.name(), "total_value_query");
        assert_eq!(
            ToolInput::SleepCommand(SleepInput {
                duration: Duration::ZERO
            })
            .name(),
            "sleep_command"
        );
        assert_eq!(
            ToolInput::OrderOutcomeListQuery(OrderOutcomeListInput {
                duration: Duration::ZERO
            })
            .name(),
            "order_outcome_list_query",
        );
        assert_eq!(
            ToolInput::ContractResolutionQuery(ContractResolutionInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "contract_resolution_query",
        );
        assert_eq!(
            ToolInput::OrderCancellationCommand(OrderCancellationInput {
                order_id: Uuid::nil(),
            })
            .name(),
            "order_cancellation_command",
        );
        assert_eq!(
            ToolInput::MarketDataSubscriptionCommand(MarketDataSubscriptionInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "market_data_subscription_command",
        );
        assert_eq!(
            ToolInput::MarketDataSubscriptionListQuery.name(),
            "market_data_subscription_list_query",
        );
        assert_eq!(
            ToolInput::MarketDataUnsubscriptionCommand(MarketDataUnsubscriptionInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "market_data_unsubscription_command",
        );
        assert_eq!(
            ToolInput::MarketDepthQuery(MarketDepthInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "market_depth_query",
        );
        assert_eq!(
            ToolInput::MarketDepthSubscriptionCommand(MarketDepthSubscriptionInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "market_depth_subscription_command",
        );
        assert_eq!(
            ToolInput::MarketDepthSubscriptionListQuery.name(),
            "market_depth_subscription_list_query",
        );
        assert_eq!(
            ToolInput::MarketDepthUnsubscriptionCommand(MarketDepthUnsubscriptionInput {
                contract_id: ContractId::new(1),
            })
            .name(),
            "market_depth_unsubscription_command",
        );
        assert_eq!(
            ToolInput::MemoryCreationCommand(MemoryCreationInput {
                key: "earnings_run".into(),
                value: "earnings momentum holds two days".into(),
            })
            .name(),
            "memory_creation_command",
        );
        assert_eq!(
            ToolInput::MemoryDeletionCommand(MemoryDeletionInput {
                key: "earnings_run".into(),
            })
            .name(),
            "memory_deletion_command",
        );
        assert_eq!(
            ToolInput::MemoryKeyListQuery.name(),
            "memory_key_list_query",
        );
        assert_eq!(
            ToolInput::MemoryRecallQuery(MemoryRecallInput {
                key: "earnings_run".into(),
            })
            .name(),
            "memory_recall_query",
        );
    }

    #[test]
    fn deserialize_memory_creation_command() {
        let input: MemoryCreationInput =
            serde_json::from_str(r#"{"key": "earnings_run", "value": "fade by day three"}"#)
                .unwrap();

        assert_eq!(input.key, "earnings_run");
        assert_eq!(input.value, "fade by day three");
    }

    #[test]
    fn deserialize_memory_recall_query() {
        let input: MemoryRecallInput = serde_json::from_str(r#"{"key": "earnings_run"}"#).unwrap();

        assert_eq!(input.key, "earnings_run");
    }

    #[test]
    fn deserialize_memory_deletion_command() {
        let input: MemoryDeletionInput =
            serde_json::from_str(r#"{"key": "earnings_run"}"#).unwrap();

        assert_eq!(input.key, "earnings_run");
    }

    #[test]
    fn deserialize_chat_message_send_command() {
        let input: ChatMessageSendInput = serde_json::from_str(
            r#"{
                "group_id": "00000000-0000-0000-0000-000000000001",
                "content": "hello"
            }"#,
        )
        .unwrap();

        assert_eq!(
            input.group_id,
            Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap(),
        );
        assert_eq!(input.content, "hello");
    }

    #[test]
    fn deserialize_chat_message_list_query() {
        let input: ChatMessageListInput = serde_json::from_str(
            r#"{"group_id": "00000000-0000-0000-0000-000000000001", "limit": 10}"#,
        )
        .unwrap();

        assert_eq!(input.limit, 10);
    }
}
