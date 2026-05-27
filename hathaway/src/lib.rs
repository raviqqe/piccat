//! Hathaway.

extern crate alloc;

mod agent;
mod agent_topology;
mod ai_client;
mod ai_client_factory;
mod bar;
mod bar_builder;
mod bar_interval;
mod bar_store;
mod broker;
mod broker_client;
mod chat_message;
mod chat_store;
mod contract_store;
mod default_topology;
mod error;
mod external_order_store;
pub mod health_check;
mod memory;
mod memory_store;
mod news_store;
mod portfolio_monitor;
#[cfg(all(test, feature = "postgres-test"))]
mod postgres_test;
mod price_tick_store;
mod prompt;
mod report_client;
mod reporter;
mod size_tick_store;
mod store;
mod tool;
mod tool_executor;
mod total_value_calculator;
mod trade_store;

pub use self::{
    agent::{Agent, AgentProfile, AgentRole},
    agent_topology::{AgentTopology, AgentTopologyEntry, AgentTopologyError},
    ai_client::{
        AiClient, AiClientError, AiResponse, JsonAiClient, JsonAiClientAdapter, JsonToolInput,
        JsonToolOutput, OpenaiClient,
    },
    ai_client_factory::{AiClientFactory, OpenaiAiClientFactory},
    bar::Bar,
    bar_builder::{BarBuilder, BarBuilderError},
    bar_interval::{BarInterval, BarIntervalError},
    bar_store::{BarStore, TursoBarStore},
    broker::{Broker, BrokerError},
    broker_client::{
        BrokerClient, BrokerClientError, ExternalOrder, InteractiveBrokersBrokerClient,
    },
    chat_message::ChatMessage,
    chat_store::{ChatStore, TursoChatStore},
    contract_store::{ContractStore, TursoContractStore},
    default_topology::default_topology,
    error::Error,
    external_order_store::{ExternalOrderStore, TursoExternalOrderStore},
    memory::Memory,
    memory_store::{MemoryStore, TursoMemoryStore},
    news_store::{NewsStore, TursoNewsStore},
    portfolio_monitor::PortfolioMonitor,
    price_tick_store::{PriceTickStore, TursoPriceTickStore},
    prompt::{
        AGGRESSIVE_RISK_DEBATER_PROMPT, BEAR_RESEARCHER_PROMPT, BULL_RESEARCHER_PROMPT,
        CONSERVATIVE_RISK_DEBATER_PROMPT, DEFAULT_PROMPT, FUNDAMENTALS_ANALYST_PROMPT,
        NEUTRAL_RISK_DEBATER_PROMPT, NEWS_ANALYST_PROMPT, PORTFOLIO_MANAGER_PROMPT,
        RESEARCH_MANAGER_PROMPT, SENTIMENT_ANALYST_PROMPT, TECHNICAL_ANALYST_PROMPT, TRADER_PROMPT,
        build_system_prompt,
    },
    report_client::{LogReportClient, ReportClient, ReportClientError},
    reporter::{ReportError, Reporter},
    size_tick_store::{SizeTickStore, TursoSizeTickStore},
    store::turso::run_turso_migrations,
    tool::{OrderResultOutput, ToolCall, ToolError, ToolInput, ToolOutput, tool_names},
    tool_executor::{ToolExecutor, ToolExecutorConfig},
    total_value_calculator::TotalValueCalculator,
    trade_store::{TradeStore, TursoTradeStore},
};

#[cfg(feature = "postgres")]
pub use self::{
    bar_store::PostgresBarStore, chat_store::PostgresChatStore,
    contract_store::PostgresContractStore, external_order_store::PostgresExternalOrderStore,
    memory_store::PostgresMemoryStore, news_store::PostgresNewsStore,
    price_tick_store::PostgresPriceTickStore, size_tick_store::PostgresSizeTickStore,
    trade_store::PostgresTradeStore,
};

#[cfg(feature = "aws")]
pub use self::report_client::AwsReportClient;
#[cfg(feature = "claude")]
pub use self::{ai_client::ClaudeClient, ai_client_factory::ClaudeAiClientFactory};
