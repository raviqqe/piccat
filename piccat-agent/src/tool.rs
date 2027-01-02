//! A tool.

mod call;
mod error;
mod input;
mod output;

pub use self::{
    call::ToolCall,
    error::ToolError,
    input::{
        BarListInput, ChatMessageListInput, ChatMessageSendInput, ContractNewsArticleInput,
        ContractNewsSubscriptionInput, ContractNewsUnsubscriptionInput, ContractResolutionInput,
        ContractSearchInput, LatestBarInput, MarketDataHistoryInput, MarketDataInput,
        MarketDataSubscriptionInput, MarketDataUnsubscriptionInput, MarketDepthInput,
        MarketDepthSubscriptionInput, MarketDepthUnsubscriptionInput, MemoryCreationInput,
        MemoryDeletionInput, MemoryRecallInput, NewsArticleInput, OrderCancellationInput,
        OrderOutcomeInput, OrderOutcomeListInput, OrderSubmissionInput, SleepInput, ToolInput,
    },
    output::{OrderOutcomeOutput, ToolOutput},
};
use schemars::JsonSchema;

/// A tool.
#[derive(Debug)]
pub struct Tool {
    name: &'static str,
    description: &'static str,
    parameters: Option<serde_json::Value>,
}

impl Tool {
    /// Returns a name.
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// Returns a description.
    pub const fn description(&self) -> &'static str {
        self.description
    }

    /// Returns parameters as a JSON schema.
    pub const fn parameters(&self) -> Option<&serde_json::Value> {
        self.parameters.as_ref()
    }

    /// Decomposes a tool into parts.
    pub fn into_parts(self) -> (&'static str, &'static str, Option<serde_json::Value>) {
        (self.name, self.description, self.parameters)
    }
}

/// Returns tool names.
pub fn tool_names() -> alloc::collections::BTreeSet<String> {
    tools().iter().map(|tool| tool.name().to_owned()).collect()
}

pub(crate) fn tools() -> [Tool; 31] {
    [
        Tool {
            name: "bar_list_query",
            description: "Query the OHLCV bars of a single contract at an interval within a recent \
                          look-back window. Each bar includes its open time, open, high, low, and \
                          close prices, volume, trade count, and volume-weighted average price, \
                          ordered from oldest to newest. The average covers only the trades \
                          counted in the volume, unlike the session-wide one from \
                          market_data_query, and equals the close price when the volume is zero. \
                          Intervals are aligned to UTC. A bar is recorded only once a trade in a \
                          later interval closes it, and intervals without trades are recorded as \
                          flat bars with zero volume at the previous close. Only bars opened since \
                          the contract was last subscribed to market data are returned.",
            parameters: Some(json_schema::<BarListInput>()),
        },
        Tool {
            name: "chat_message_list_query",
            description: "List the most recent messages in a chat group by its UUID, oldest first \
                          within the limit. Each entry includes the chat group UUID, sender, \
                          content, and creation time.",
            parameters: Some(json_schema::<ChatMessageListInput>()),
        },
        Tool {
            name: "chat_message_send_command",
            description: "Send a message into a chat group identified by its UUID. The sender is \
                          attributed automatically from the executor configuration. Fails if the \
                          chat group does not exist or is not accessible to the executor.",
            parameters: Some(json_schema::<ChatMessageSendInput>()),
        },
        Tool {
            name: "contract_news_article_query",
            description: "Query the news headlines for a single contract within a recent look-back \
                          window. Each entry includes the provider, publication time, headline, \
                          and body. The contract must have been subscribed to contract news first \
                          with contract_news_subscription_command.",
            parameters: Some(json_schema::<ContractNewsArticleInput>()),
        },
        Tool {
            name: "contract_news_subscription_command",
            description: "Subscribe to real-time news headlines tied to a single contract from \
                          every news provider the broker account is entitled to so that subsequent \
                          contract_news_article_query calls return the latest headlines for that \
                          contract. The subscription is idempotent: calling this for a contract \
                          that is already subscribed is a no-op. Contract news is independent from \
                          the broad tape and may require a separate broker entitlement.",
            parameters: Some(json_schema::<ContractNewsSubscriptionInput>()),
        },
        Tool {
            name: "contract_news_unsubscription_command",
            description: "Unsubscribe from news headlines for a contract by its ID. Subsequent \
                          contract_news_article_query calls fail until the contract is subscribed \
                          again. The contract's market data and market depth subscriptions are \
                          left untouched.",
            parameters: Some(json_schema::<ContractNewsUnsubscriptionInput>()),
        },
        Tool {
            name: "contract_search_query",
            description: "Search contracts by symbol and currency. Returns matching contracts \
                          including their ID, symbol, currency, exchange, price increments, and \
                          lot size. Each price increment applies to prices from its lower bound \
                          up to the lower bound of the next one. The broker rejects a limit price \
                          that is not a multiple of the price increment that applies to it and an \
                          order quantity that is not a multiple of the lot size if there is one. \
                          The price increments are those of the broker's smart routing, and a \
                          single exchange may require larger ones.",
            parameters: Some(json_schema::<ContractSearchInput>()),
        },
        Tool {
            name: "contract_resolution_query",
            description: "Resolve a contract ID to the same contract information as \
                          contract_search_query. Use this to recover contract information for IDs \
                          obtained from previous tool outputs such as portfolios or orders.",
            parameters: Some(json_schema::<ContractResolutionInput>()),
        },
        Tool {
            name: "latest_bar_query",
            description: "Query the latest closed OHLCV bar of a single contract at an interval. \
                          The volume-weighted average price of the bar covers only the trades \
                          counted in its volume, unlike the session-wide one from \
                          market_data_query, and equals the close price when the volume is zero. \
                          Returns null if no bar has been closed since the contract was last \
                          subscribed to market data. The bar in progress is not included, so use \
                          market_data_query for the latest price.",
            parameters: Some(json_schema::<LatestBarInput>()),
        },
        Tool {
            name: "market_data_history_query",
            description: "Query the price and size tick history for a single contract within a \
                          recent look-back window. Returns the raw ticks ordered from oldest to \
                          newest, clamped to when the contract was last subscribed.",
            parameters: Some(json_schema::<MarketDataHistoryInput>()),
        },
        Tool {
            name: "market_data_query",
            description: "Query the latest market data for a single contract including OHLCV, \
                          bid/ask, volatility, and week-range highs/lows.",
            parameters: Some(json_schema::<MarketDataInput>()),
        },
        Tool {
            name: "market_data_subscription_command",
            description: "Subscribe to market data for a contract by its ID so that subsequent \
                          market data queries return up-to-date ticks.",
            parameters: Some(json_schema::<MarketDataSubscriptionInput>()),
        },
        Tool {
            name: "market_data_subscription_list_query",
            description: "List the contracts currently subscribed to market data. Each entry \
                          includes the same contract information as contract_search_query. Use \
                          this to review which contracts have live market data before querying \
                          market_data_query or market_data_history_query.",
            parameters: None,
        },
        Tool {
            name: "market_data_unsubscription_command",
            description: "Unsubscribe from market data for a contract by its ID. Subsequent market \
                          data queries fail, and orders for the contract are rejected, until the \
                          contract is subscribed again. The contract's market depth and contract \
                          news subscriptions are left untouched.",
            parameters: Some(json_schema::<MarketDataUnsubscriptionInput>()),
        },
        Tool {
            name: "market_depth_query",
            description: "Query the latest order book snapshot for a single contract. Returns up \
                          to the depth the broker has been subscribed for (currently up to 20 \
                          levels per side where available), ordered from best to worst per side, \
                          with price, size, and the market maker or exchange where available. The \
                          contract must be subscribed to market depth first via \
                          market_depth_subscription_command; an empty book is returned between a \
                          successful subscription and the first depth update from the broker.",
            parameters: Some(json_schema::<MarketDepthInput>()),
        },
        Tool {
            name: "market_depth_subscription_command",
            description: "Subscribe to market depth updates for a contract by its ID so that \
                          subsequent market depth queries return the latest order book snapshot. \
                          Market depth subscriptions are independent from market data \
                          subscriptions and may require a separate broker entitlement.",
            parameters: Some(json_schema::<MarketDepthSubscriptionInput>()),
        },
        Tool {
            name: "market_depth_subscription_list_query",
            description: "List the contracts currently subscribed to market depth. Each entry \
                          includes the same contract information as contract_search_query. Market \
                          depth subscriptions are independent from market data subscriptions.",
            parameters: None,
        },
        Tool {
            name: "market_depth_unsubscription_command",
            description: "Unsubscribe from market depth updates for a contract by its ID. \
                          Subsequent market depth queries fail until the contract is subscribed \
                          again. The contract's market data subscription is left untouched.",
            parameters: Some(json_schema::<MarketDepthUnsubscriptionInput>()),
        },
        Tool {
            name: "memory_creation_command",
            description: "Create or replace a memory that survives process restarts and releases. \
                          The memory is identified by a free-form key you choose; calling this \
                          again with the same key replaces the prior value (the previous version is \
                          soft-deleted for audit). Reserve memories for high-value, reusable \
                          observations: strategy lessons, regime calls, mistake postmortems, or \
                          instrument-specific intelligence. Use short, stable, snake_case keys and \
                          discover existing keys via memory_key_list_query before introducing new \
                          ones.",
            parameters: Some(json_schema::<MemoryCreationInput>()),
        },
        Tool {
            name: "memory_deletion_command",
            description: "Delete a memory by its key. Deletions are stored as a soft delete: the \
                          row is kept for audit but no longer surfaces via memory_recall_query or \
                          memory_key_list_query. Deleting a key that does not exist or is already \
                          deleted is a silent no-op.",
            parameters: Some(json_schema::<MemoryDeletionInput>()),
        },
        Tool {
            name: "memory_key_list_query",
            description: "List all active memory keys with their creation times, newest first. \
                          Use this to discover the keys available before recalling specific \
                          memories with memory_recall_query.",
            parameters: None,
        },
        Tool {
            name: "memory_recall_query",
            description: "Retrieve a single memory by its key. Returns the memory if it exists \
                          and has not been deleted, or null otherwise.",
            parameters: Some(json_schema::<MemoryRecallInput>()),
        },
        Tool {
            name: "news_article_query",
            description: "Query the news headlines from the broad tape within a recent look-back \
                          window. Each entry includes the provider, article ID, publication time, \
                          and headline text.",
            parameters: Some(json_schema::<NewsArticleInput>()),
        },
        Tool {
            name: "order_analysis_query",
            description: "Simulate a trade order without placing it. The order is validated \
                          against the same risk rules as a real submission and sent to the broker \
                          as a what-if request. Returns the simulated commission and its currency \
                          immediately on success, or a rejection reason on failure.",
            parameters: Some(json_schema::<OrderSubmissionInput>()),
        },
        Tool {
            name: "order_cancellation_command",
            description: "Cancel a previously submitted trade order by its UUID. The cancellation \
                          request is sent to the broker; the order's status becomes cancelled \
                          once the broker confirms, and any quantity filled before then stays \
                          filled. Executions can still arrive shortly after the cancellation, so \
                          check portfolio_query before replacing the remaining quantity. Fails if \
                          the order is unknown or already filled, cancelled, or rejected.",
            parameters: Some(json_schema::<OrderCancellationInput>()),
        },
        Tool {
            name: "order_outcome_list_query",
            description: "Query the outcomes of orders with any activity within the most recent \
                          look-back window. Returns each order's details along with its status, \
                          its fulfillment if any quantity has filled, and its cancellation or \
                          rejection reason if any, ordered from oldest to newest.",
            parameters: Some(json_schema::<OrderOutcomeListInput>()),
        },
        Tool {
            name: "order_outcome_query",
            description: "Query the outcome of a previously submitted order by its UUID. Returns \
                          the order details, its status, its fulfillment if any quantity has \
                          filled, and its cancellation or rejection reason if any. A cancelled \
                          or rejected order can carry a fulfillment. Executions can still arrive \
                          shortly after its status changes, so check portfolio_query before \
                          replacing the remaining quantity.",
            parameters: Some(json_schema::<OrderOutcomeInput>()),
        },
        Tool {
            name: "order_submission_command",
            description: "Submit a trade order. The order is validated against risk rules and \
                          submitted to the broker. Returns the submitted order on success, or an \
                          error message if validation fails or the broker rejects the order. The \
                          broker can also reject the order later, and such a rejection appears in \
                          the order's outcome from order_outcome_query.",
            parameters: Some(json_schema::<OrderSubmissionInput>()),
        },
        Tool {
            name: "portfolio_query",
            description: "Query the current portfolio including cash balances by currency, \
                          settled cash if available and buying power of the whole account in its \
                          base currency, and all positions with contract ID, symbol, \
                          quantity, average cost, and current market value if available.",
            parameters: None,
        },
        Tool {
            name: "sleep_command",
            description: "Pause before the next analysis cycle. Use shorter intervals during \
                          volatile markets or when monitoring active positions, and longer \
                          intervals during stable periods.",
            parameters: Some(json_schema::<SleepInput>()),
        },
        Tool {
            name: "total_value_query",
            description: "Query total portfolio values per currency, valuing each position at its \
                          latest market price when available and falling back to the cost basis \
                          otherwise.",
            parameters: None,
        },
    ]
}

fn json_schema<T: JsonSchema>() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(T)).expect("schema serialization");

    enforce_strict_schema(&mut value);

    value
}

fn enforce_strict_schema(value: &mut serde_json::Value) {
    if let Some(object) = value.as_object_mut() {
        if object.get("type").and_then(serde_json::Value::as_str) == Some("object") {
            object
                .entry("additionalProperties")
                .or_insert(serde_json::Value::Bool(false));
        }

        for (_, value) in object.iter_mut() {
            enforce_strict_schema(value);
        }
    } else if let Some(array) = value.as_array_mut() {
        for value in array.iter_mut() {
            enforce_strict_schema(value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_snapshot;
    use jsonschema::Draft;

    #[test]
    fn build_definitions() {
        assert_eq!(tools().len(), 31);
    }

    #[test]
    fn snapshot_tool_schemas() {
        for tool in tools() {
            assert_snapshot!(
                tool.name(),
                tool.parameters()
                    .map(|parameters| serde_json::to_string_pretty(parameters).unwrap())
                    .unwrap_or_default()
            );

            assert!(
                tool.parameters()
                    .map(|schema| jsonschema::options()
                        .with_draft(Draft::Draft202012)
                        .build(schema)
                        .is_ok())
                    .unwrap_or(true)
            );
        }
    }

    #[test]
    fn enforce_strict_on_parameterized_tools() {
        for parameters in tools().iter().filter_map(|tool| tool.parameters()) {
            assert_eq!(
                parameters.get("additionalProperties"),
                Some(&serde_json::Value::Bool(false)),
            );
        }
    }
}
