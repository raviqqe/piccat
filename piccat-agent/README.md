# Piccat Agent

The trading agent.

## Overview

Piccat Agent is an AI-powered stock and ETF trading agent that runs as a persistent server. It continuously analyzes market conditions using an AI model, executes trades through a brokerage, and persists all decisions and trade history to a database.

## Constraints

- Cash account only: no margin, no short selling, no leverage.
- US equities only: stocks and ETFs listed on NYSE, NASDAQ, or CBOE.
- No options: equity orders only.

## Architecture

```mermaid
graph TD
  main["main.rs<br/>(wiring & configuration)"]
  agent["Agent<br/>(orchestration & risk rules)"]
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

## Configuration

Run `piccat-agent --help` for the options. Piccat accepts only registered clients. Run `piccat-agent client-id` with only the key option to print a client ID, and see [the readme file of Piccat](https://github.com/raviqqe/piccat/blob/main/piccat/README.md) for how to create a key and register a client.
