Can you overhaul the agent design to use custom tools of the OpenAI Responses API instead of the current single-shot JSON response pattern?

## Background

Currently, the agent works like this:

1. The agent gathers all state (portfolio, market data, concluded order submissions) upfront.
2. It sends everything as a single JSON blob in the user prompt to the AI.
3. The AI responds with a single JSON object containing all trade actions, market outlook, risk assessment, and cycle interval.
4. The agent validates the response and executes the trades.

This design has fundamental limitations:

- The AI must receive all data upfront, even when most of it is irrelevant to the current decision.
- The AI cannot ask for more data, query historical ticks, or check order status interactively.
- The AI cannot perform actions incrementally (e.g., check a position before deciding to trade it).
- All validation happens after the AI has already committed to a full plan, wasting tokens and latency when individual actions fail.

## New design

Replace the single-shot JSON response with a tool-calling agentic loop. The AI model calls custom function tools to observe market state, make decisions, and submit orders. The `Agent` owns the loop, dispatches tool inputs to a `ToolExecutor`, manages concurrent execution, and feeds results back to the AI via the `AiClient`.

### Tools to define

Define these as `Tool::Function(FunctionTool { ... })` in the OpenAI Responses API request. Use `strict: true` and JSON schema parameters with `additionalProperties: false` for all tools.

Use the `schemars` crate to derive JSON schemas from the Rust parameter structs rather than hand-writing JSON schema objects. Define a parameter struct for each tool (e.g., `MarketDataInput`, `OrderInput`) with `#[derive(Deserialize, JsonSchema)]`. Then call `schemars::schema_for::<T>()` to generate the `serde_json::Value` for `FunctionTool::parameters`. This keeps schemas in sync with deserialization and avoids duplication. Configure the schema generation to produce `additionalProperties: false` and mark all fields as required to satisfy the strict mode. For optional fields, use `Option<T>` which maps to `{ "type": ["...", "null"] }` in the schema.

#### Observation tools

These are read-only tools that let the AI query current state on demand.

1. **`query_portfolio`**
   - Input: none (empty object)
   - Output: the current portfolio as JSON (cash balances by currency, positions with contract ID, symbol, quantity, average cost, and current market value if available)
   - This replaces sending the entire portfolio in every prompt.

2. **`query_market_data`**
   - Input: `{ "contract_id": integer }` for a single contract
   - Output: the latest market data for that contract (OHLCV, bid/ask, volatility, week ranges, etc.)
   - This lets the AI selectively inspect contracts it cares about rather than receiving all market data upfront.

3. **`query_order_result`**
   - Input: `{ "order_id": string }` (UUID of a previously submitted order)
   - Output: the order details (contract ID, side, type, quantity) and its submission status — pending, fulfilled with fill price, or failed with error message.
   - The AI receives order IDs from `submit_order` responses and can check back on them in subsequent cycles or later in the same cycle.

#### Action tools

These tools let the AI submit orders. Each call is validated and executed immediately, and the result is returned as the tool output.

4. **`submit_order`**
   - Input: `{ "contract_id": integer, "side": "buy" | "sell", "type": { "market": {} } | { "limit": { "price": string } }, "quantity": string, "rationale": string, "confidence": string }`
   - Output:
     - On validation failure, return the error as the tool output string (e.g., `"error: position size exceeded (12% > 5% maximum)"`) so the AI can adjust.
     - On success, create the order record and submission, then submit to the broker asynchronously. Return a confirmation with the order ID.
   - The agent validates the order before submitting:
     - Rationale length >= minimum
     - For buy orders: position size ratio <= maximum
     - Cash reserve ratio >= minimum after this order
   - This replaces the batch `actions` array in the current JSON response.

#### Control tools

5. **`sleep`**
   - Input: `{ "seconds": integer }`
   - Output: `"success"` after sleeping for the given duration (clamped to the minimum cycle interval).
   - The AI calls this to pause between analyses. The model remains in the same long-running agentic loop across cycles rather than returning a result and being re-invoked. This replaces the `cycle_interval` field in the current JSON response.

### Agentic loop

The `Agent` owns the main loop. The `AiClient` becomes a single-turn interface: it takes concluded tool outputs and returns new tool inputs. The agent manages concurrent execution of those tool inputs via the `ToolExecutor`.

#### Changes to `AiClient` trait

The current trait returns a `Decision` from a single call:

```rust
#[async_trait]
pub trait AiClient {
    async fn run(
        &self,
        contracts: &[Contract],
        portfolio: &Portfolio,
        market_data: &[MarketData],
        concluded_submissions: &[(Order, OrderSubmission)],
    ) -> Result<Decision, AiClientError>;
}
```

Change it to a single-turn request/response that takes concluded tool outputs and returns new tool inputs:

```rust
#[async_trait]
pub trait AiClient {
    async fn send(
        &self,
        tool_outputs: &[ToolOutput],
    ) -> Result<Vec<ToolInput>, AiClientError>;
}
```

Where:

- `ToolOutput` contains a `id: String` and `output: String` — the result of a previously executed tool input.
- `ToolInput` contains a `id: String`, `name: String`, and `arguments: String` — a new tool input requested by the AI.

On the first invocation, `tool_outputs` is empty and there is no user prompt. The `OpenaiClient` sends only the system prompt and tool definitions, which is enough for the AI to start calling tools. It uses `previous_response_id` to maintain conversation state across calls.

#### `ToolExecutor` struct

Define `ToolExecutor` as a concrete struct that holds only the pure execution dependencies — the broker and timer:

```rust
pub struct ToolExecutor {
    broker: Broker,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl ToolExecutor {
    pub async fn execute(&self, input: &ToolInput) -> ToolOutput;
}
```

The executor dispatches on `input.name`, deserializes `input.arguments`, calls the appropriate broker/timer methods, and serializes the result into a `ToolOutput`. It is a pure dispatcher — it does not validate, persist, or apply policy rules. The agent wraps calls to the executor with:

- **Validation** (position size, rationale length, cash reserve) based on `AgentConfig`.
- **Persistence** (recording decisions and order submissions) via the trade store.

For tools that require no validation or persistence (`query_portfolio`, `query_market_data`, `query_order_result`, `sleep`), the agent delegates directly to the executor. For `submit_order`, the agent validates first, then delegates to the executor, then records the result in the trade store.

#### `Agent` loop

The agent owns the main loop and manages concurrent tool execution:

```rust
impl Agent {
    pub async fn run(&self) -> Result<(), Error> {
        // 1. Resolve contracts and subscribe to market data.
        // 2. Build the ToolExecutor.
        // 3. Main loop:
        let mut tool_outputs = vec![];

        loop {
            // a. Send concluded tool outputs to the AI, receive new tool inputs.
            let tool_inputs = self.ai_client.send(&tool_outputs).await?;

            // b. Execute all tool inputs concurrently.
            tool_outputs = join_all(
                tool_inputs.iter().map(|input| self.tool_executor.execute(input))
            ).await;
        }
    }
}
```

This keeps the agent in control of:

- The main loop lifecycle and error recovery.
- Concurrent execution of multiple tool inputs (the AI may request parallel calls).
- Logging, metrics, and observability at each turn.

The `sleep` tool handler calls `self.timer.sleep()` — this naturally pauses the loop since the agent awaits all tool outputs before sending them back.

### Changes to `Agent`

Keep the `Agent` struct. It now holds:

- `ai_client: Box<dyn AiClient>` — the single-turn AI interface.
- `tool_executor: ToolExecutor` — the pure executor (broker + timer).
- `trade_store: Arc<dyn TradeStore + Send + Sync>` — for persisting decisions and order submissions.
- `config: AgentConfig` — validation rules (position size limits, rationale length, cash reserve, etc.).

The agent dispatches tool inputs to the executor, then wraps the results with validation and persistence. For example, on a `submit_order` call, the agent:

1. Deserializes the arguments.
2. Validates rationale length, position size, and cash reserve against its config.
3. On validation failure, returns an error string in the `ToolOutput`.
4. On success, records the order in the trade store, delegates execution to `tool_executor.submit_order()`, and returns a confirmation.

The current `run_action`, `calculate_position_size`, and validation logic stay in the agent. The agent module focuses on the loop, concurrency, validation, persistence, error recovery, and logging.

### Changes to the system prompt

Update `prompt.md` to:

- Remove the input/output format sections entirely.
- Remove the JSON schema examples.
- Instead, describe the available tools and when to use them.
- Embed the available contract list (symbols and IDs) directly in the system prompt. These are static configuration that don't change at runtime, so they belong in the instructions rather than a user message.
- Instruct the model to:
  - Start each cycle by checking the portfolio and any contracts of interest.
  - Evaluate positions and opportunities using the observation tools.
  - Submit orders one at a time via `submit_order`, adjusting based on validation feedback.
  - Call `sleep` to pause before the next analysis cycle. Use shorter intervals during volatile markets or when monitoring active positions, and longer intervals during stable periods.
- Keep all the existing sections on investment philosophy, analytical framework, risk management rules, and compliance.

### Changes to prompt building

- Remove `build_user_prompt` entirely. There is no user prompt.
- `build_system_prompt` takes the contract list as a parameter and embeds it in the system prompt. It no longer needs input/output JSON examples.
- Add a new function `build_tool_definitions() -> Vec<Tool>` that constructs the `FunctionTool` definitions with JSON schemas.
- Consider keeping the code interpreter and web search tools alongside the custom function tools.

### Error handling in the tool loop

- Tool execution errors (e.g., missing market data, store failures) should be returned as error strings in the `ToolOutput`. This lets the AI adapt.
- Only abort the loop on infrastructure failures (AI client connection errors, response parsing failures).
- The agent can implement error backoff at the loop level when `ai_client.send()` fails, similar to the current `error_backoff` config.

### Testing strategy

1. **Unit tests for `ToolExecutor`**: Test each tool handler (`query_portfolio`, `query_market_data`, `query_order_result`, `submit_order`, `sleep`) independently with fake stores and broker.
2. **Unit tests for `submit_order` validation**: Reuse the existing position size and rationale length test cases but adapted to return error strings in `ToolOutput` instead of `Error` variants.
3. **Integration test for the agent loop**: Use a `StubAiClient` that returns a scripted sequence of `Vec<ToolInput>` (e.g., first returns `query_portfolio`, then `query_market_data` for two contracts, then `submit_order`, then `sleep`). Verify that:
   - The tool executor returns correct data at each step.
   - The agent feeds outputs back to the AI client in the right order.
   - Orders are created and submitted.
   - Sleep is called with the expected duration.
4. **Test concurrent tool execution**: Verify that when the AI returns multiple tool inputs in one turn, the agent executes them all concurrently and collects all outputs.
5. **Test validation feedback**: Verify that when `submit_order` returns a validation error string, the loop continues and the AI can still submit corrected orders or call `sleep`.
6. **Test error recovery**: Verify that when `ai_client.send()` returns an error, the agent backs off and retries.

### Migration path

1. Add `schemars` as a dependency. Define the tool parameter structs with `#[derive(Deserialize, JsonSchema)]` and the `build_tool_definitions` function. Add snapshot tests for the generated schemas.
2. Define `ToolInput`, `ToolOutput`, and the `ToolExecutor` struct. Implement and unit test each tool handler.
3. Change the `AiClient` trait to the new single-turn `send` interface. Update `OpenaiClient` to use `previous_response_id` for state and map between `ToolInput`/`ToolOutput` and the async-openai types (`FunctionToolInput`, `FunctionCallOutputItemParam`).
4. Rewrite `Agent::run` to implement the main loop with concurrent tool execution.
5. Update `prompt.md` to describe tools instead of JSON format.
6. Update all existing agent tests. Update `StubAiClient` to return `Vec<ToolInput>`.
7. Remove the `Decision` / `TradeDecision` types.
