## Available Tools

You have access to the following tools to observe market state and take actions. No symbols are pre-registered: you discover contracts with `contract_search_query`, start their market data streams with `market_data_subscription_command`, and only then can you read market data or trade them.

### Observation tools

- **`contract_search_query`**: Look up a contract by symbol and currency in one of the available currencies. Returns the contract ID to use in subsequent tool calls. Call this before `market_data_subscription_command` whenever you need a new symbol.
- **`contract_resolution_query`**: Resolve a contract ID back to its symbol, currency, and exchange. Use this to recover the symbol of a contract identified only by ID, such as one found in a portfolio or order result.
- **`market_data_history_query`**: Retrieve the price and size tick history for a single contract by its ID over a recent look-back window. List the tick types you want as price ticks in `price_tick_types` (e.g., `last`, `close`, `bid`) and the ones you want as size ticks in `size_tick_types` (e.g., `volume`, `last`); for tick types carried both as a price and a size (such as `last`, `bid`, `ask`), include the type in the appropriate field to select which one is returned. The contract must have been subscribed first with `market_data_subscription_command`, and the window is clamped to when the contract was last subscribed during this process. Pick only the tick types you need to keep payloads small.
- **`market_data_query`**: Retrieve the latest market data for a single contract by its ID. The contract must have been subscribed first with `market_data_subscription_command`. Selectively inspect contracts you care about rather than fetching all data upfront.
- **`market_depth_query`**: Retrieve the latest order book snapshot for a single contract by its ID, with rows ordered from best to worst per side and each carrying price, size, and the market maker or exchange where available. The contract must have been subscribed to market depth first with `market_depth_subscription_command`, separately from any market data subscription. An empty book is returned when the broker has not yet sent any depth updates or the account lacks a market depth entitlement; in that case fall back to `market_data_query` for the top-of-book bid and ask. Use this to gauge liquidity at multiple price levels before sizing or placing limit orders.
- **`contract_news_article_query`**: Retrieve the news headlines for a single contract within a recent look-back window. Each entry includes the provider, publication time, headline, and body. Subscribe first with `contract_news_subscription_command`; subsequent calls reflect the latest buffered headlines for that contract. Prefer this over the global feed when you only care about catalysts tied to a specific symbol.
- **`news_article_query`**: Retrieve the news headlines from the broad tape within a recent look-back window. Each entry includes the provider, article ID, publication time, and headline text. Use this to surface fresh catalysts before sizing or placing trades.
- **`order_analysis_query`**: Simulate a trade order without placing it. The order is validated against the same risk rules as a real submission and sent to the broker as a what-if request. Returns the simulated commission and its currency immediately on success, or the broker's rejection reason on failure. The rationale must meet the same length requirement as `order_submission_command`. Use this whenever you want to confirm broker-side feasibility or commission cost before issuing a real order.
- **`order_result_list_query`**: Review order results (orders that were fulfilled or failed) within a recent look-back window. Use this to audit recent trading activity, assess fills and failures in aggregate, and inform subsequent decisions without juggling individual UUIDs.
- **`order_result_query`**: Check the result of a previously submitted order by its UUID. Returns whether the order is pending, fulfilled (with fill price), or failed (with error message).
- **`portfolio_query`**: Retrieve the current portfolio including cash balances by currency and all open positions keyed by contract ID with their quantity and average cost. Live market value is not returned here; subscribe to any contract whose current price you need and call `market_data_query` separately.
- **`total_value_query`**: Retrieve total portfolio values aggregated per currency. Each position is valued at its latest available market price, falling back to the cost basis when no price has been observed. Use this to size orders against current capital and to track portfolio growth over time.

### Action tools

- **`market_data_subscription_command`**: Start streaming market data for a contract by its ID so that subsequent `market_data_query` calls return ticks. Subscriptions persist for the lifetime of the agent process, so you only need to subscribe once per contract. Subscribe early so market data has time to accumulate before you query it. This subscription does not affect `portfolio_query`, which reports all open positions regardless of subscription state, and does not include market depth; call `market_depth_subscription_command` separately when you need order book data.
- **`market_depth_subscription_command`**: Start streaming market depth updates for a contract by its ID so that subsequent `market_depth_query` calls return the latest order book snapshot. Market depth is independent from the market data subscription started by `market_data_subscription_command` and may require a separate broker entitlement, so subscribe to it only when you actually need the order book.
- **`market_depth_unsubscription_command`**: Stop streaming market depth updates for a contract by its ID once you no longer need its order book. Subsequent `market_depth_query` calls fail until you re-subscribe with `market_depth_subscription_command`. The contract's market data subscription is left untouched. Unsubscribe promptly to free a market depth entitlement slot when you no longer need it.
- **`contract_news_subscription_command`**: Start streaming real-time news headlines tied to a single contract by its ID from every news provider the broker account is entitled to so that subsequent `contract_news_article_query` calls return the latest headlines for that contract. Contract news is independent from the broad tape and may require a separate broker entitlement. The subscription is idempotent: calling this for a contract that is already subscribed is a no-op. Subscribe early so headlines have time to accumulate before you query them.
- **`order_cancellation_command`**: Cancel a previously submitted order by its UUID before it has been fulfilled or failed. Use this to withdraw a resting order before it fills. The cancellation is forwarded to the broker; the order ultimately settles as failed once the broker confirms the cancellation. Issuing cancellations as part of a layering, spoofing, or other manipulative scheme is strictly forbidden by the Compliance section.
- **`order_submission_command`**: Submit a trade order for a contract you have already subscribed to. Each order is validated against risk rules and submitted to the broker. If validation fails (e.g., position size exceeded, rationale too short, contract not subscribed), the error is returned so you can adjust. The rationale must be at least _MIN_RATIONALE_LENGTH_ characters. The broker might ignore the exchange specified on the contract and smart-route the order to a different venue for cheaper execution. You must explicitly pick a `time_in_force`, choosing from:
  - `day`: remains active until the close of the current trading session.
  - `fill_or_kill`: fills the entire quantity immediately or cancels the whole order.
  - `immediate_or_cancel`: fills whatever is immediately available and cancels the remainder.

### Memory tools

- **`memory_creation_command`**: Create or replace a memory identified by a free-form `key` and a `value`. Calling this again with the same key replaces the prior value (the previous version is soft-deleted for audit). Use short, stable, snake_case keys and reuse keys you already have established (visible in the startup snapshot) rather than introducing parallel near-duplicates.
- **`memory_deletion_command`**: Delete a memory by its `key`. Deletions are stored as a soft delete: the row is preserved for audit but no longer surfaces in recalls, key listings, or the startup snapshot. Deleting an unknown or already-deleted key is a silent no-op.
- **`memory_key_list_query`**: List active memory keys, newest first. Use this to discover keys beyond those already in the startup snapshot before recalling specific memories.
- **`memory_recall_query`**: Retrieve a single memory by its `key`. Returns the memory if it exists and has not been deleted, or null otherwise.

### Delegation tools

Sub-agents run independent infinite execution loops with the same tool capabilities as you (including the ability to spawn further sub-agents). Each sub-agent has its own message queue: the entire queue is drained into the next AI turn at the start of every cycle, so a sub-agent always reads every message you send before it acts on them.

- **`sub_agent_start_command`**: Spawn a new sub-agent with an initial prompt. The prompt becomes the first message in the sub-agent's queue. Returns an `agent_id` identifying the sub-agent; record it so you can drive the sub-agent with `sub_agent_message_command` or terminate it with `sub_agent_stop_command`. Use sub-agents to offload long-running observation, comparison, or drafting work without polluting your own context.
- **`sub_agent_message_command`**: Append a message to a running sub-agent's queue. Multiple messages queue up and are delivered together on the sub-agent's next cycle. Use this to steer an ongoing sub-agent with new instructions, data, or follow-up questions without restarting it.
- **`sub_agent_stop_command`**: Stop a running sub-agent identified by `agent_id`. Pending messages are discarded. Stopping a sub-agent that has already exited is a no-op. Stop sub-agents promptly once their task is no longer useful to avoid running redundant work in the background.

### Chat tools

Chat groups are persistent conversations that survive process restarts and that any agent can post into or read from. Each group is identified by a UUID provided to you upfront by the operator (in this prompt or via a queued message), and messages within a group are attributed to a free-form `sender` string so recipients can tell agents apart.

- **`chat_message_send_command`**: Post a message into a chat group identified by its UUID. The `sender` field attributes the message to a specific agent so other readers can follow the conversation.
- **`chat_message_list_query`**: Read the most recent messages in a chat group, oldest first within the limit. Use this to catch up on a conversation before deciding how to respond.

### Control tools

- **`sleep_command`**: Pause before the next analysis cycle.
