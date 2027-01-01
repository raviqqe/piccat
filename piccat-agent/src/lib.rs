#![doc = include_str!("../README.md")]
#![cfg_attr(all(doc, not(doctest)), feature(doc_cfg))]

extern crate alloc;

mod agent;
mod agent_topology;
mod ai_client;
mod ai_client_factory;
mod chat_message;
mod chat_store;
mod default_topology;
mod error;
mod memory;
mod memory_store;
mod portfolio_monitor;
#[cfg(all(test, feature = "postgres-test"))]
mod postgres_test;
mod prompt;
mod report_client;
mod reporter;
mod store;
#[cfg(test)]
mod test;
mod tool;
mod tool_executor;
mod total_value_calculator;

pub use self::{
    agent::{Agent, AgentProfile, AgentRole},
    agent_topology::{AgentTopology, AgentTopologyEntry, AgentTopologyError},
    ai_client::{
        AiClient, AiClientError, AiResponse, JsonAiClient, JsonAiClientAdapter, JsonToolInput,
        JsonToolOutput, OpenaiClient,
    },
    ai_client_factory::{AiClientFactory, OpenaiAiClientFactory},
    chat_message::ChatMessage,
    chat_store::ChatStore,
    default_topology::default_topology,
    error::Error,
    memory::{Memory, MemoryKey},
    memory_store::MemoryStore,
    portfolio_monitor::PortfolioMonitor,
    prompt::{
        AGGRESSIVE_RISK_DEBATER_PROMPT, BEAR_RESEARCHER_PROMPT, BULL_RESEARCHER_PROMPT,
        CONSERVATIVE_RISK_DEBATER_PROMPT, DEFAULT_PROMPT, FUNDAMENTALS_ANALYST_PROMPT,
        NEUTRAL_RISK_DEBATER_PROMPT, NEWS_ANALYST_PROMPT, PORTFOLIO_MANAGER_PROMPT,
        RESEARCH_MANAGER_PROMPT, SENTIMENT_ANALYST_PROMPT, TECHNICAL_ANALYST_PROMPT, TRADER_PROMPT,
        build_system_prompt,
    },
    report_client::{LogReportClient, ReportClient, ReportClientError},
    reporter::{ReportError, Reporter},
    tool::{OrderOutcomeOutput, ToolCall, ToolError, ToolInput, ToolOutput, tool_names},
    tool_executor::{ToolExecutor, ToolExecutorConfig},
    total_value_calculator::{TotalValueCalculator, TotalValueError},
};

#[cfg(feature = "postgres")]
pub use self::{
    chat_store::PostgresChatStore, memory_store::PostgresMemoryStore,
    store::postgres::run_postgres_migrations,
};
#[cfg(any(test, feature = "turso"))]
pub use self::{
    chat_store::TursoChatStore, memory_store::TursoMemoryStore, store::turso::run_turso_migrations,
};

#[cfg(feature = "aws")]
pub use self::report_client::AwsReportClient;
#[cfg(feature = "claude")]
pub use self::{ai_client::ClaudeClient, ai_client_factory::ClaudeAiClientFactory};
