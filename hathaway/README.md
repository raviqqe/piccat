# Hathaway

## Overview

Hathaway is an AI-powered stock and ETF trading agent that runs as a persistent server. It continuously analyzes market conditions using an AI model, executes trades through a brokerage, and persists all decisions and trade history to a database.

## Constraints

- Cash account only: no margin, no short selling, no leverage.
- US equities only: stocks and ETFs listed on NYSE, NASDAQ, or CBOE.
- No options: equity orders only.

## Architecture

```mermaid
graph TD
  main["main.rs<br/>(wiring & configuration)"]
  agent["TradingAgent<br/>(orchestration & risk rules)"]
  ai[AiClient]
  broker[BrokerClient]
  store[TradeStore]
  openai[OpenAI API]
  ib[IB Client Portal]
  pg[PostgreSQL]

  main --> agent
  agent --> ai
  agent --> broker
  agent --> store
  ai --> openai
  broker --> ib
  store --> pg
```

## Risk management

The agent enforces these constraints in code, independent of the AI model:

| Rule                  | Value |
| --------------------- | ----- |
| Minimum cash reserve  | 5%    |
| Maximum position size | 5%    |
| Cash account only     | -     |

Additional risk rules (sector concentration, stop-loss, profit-taking) are embedded in the AI system prompt and enforced by the model's recommendations.

## AI system prompt

The prompt in `prompt.rs` establishes:

- Persona: A senior equity trader and research analyst with 30+ years of experience spanning institutional asset management and active day trading.
- Investment philosophy: Multi-horizon alpha combining long-term core positions with tactical swing trades and opportunistic intraday trades, quality bias, margin of safety, and capital preservation.
- Analytical framework: Fundamental (valuation, earnings quality, moat), technical (moving averages, RSI, volume), and macroeconomic (Fed policy, yield curve, PMI).
- Output format: Structured JSON matching the `TradeDecision` type, ensuring reliable parsing.

## Monetary precision

All monetary values use `rust_decimal::Decimal` to avoid floating-point rounding errors. Prices, quantities, costs, and ratios are all represented as exact decimals throughout the domain layer and serialization boundary.
