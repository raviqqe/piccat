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
mod broker_kind;
mod cache;
mod chat_message;
mod chat_store;
mod contract;
mod contract_id;
mod contract_store;
mod currency;
mod default_topology;
mod error;
mod external_order_store;
pub mod health_check;
mod job;
mod market_data;
mod market_data_history;
mod market_depth;
mod memory;
mod memory_store;
mod news_article;
mod news_store;
mod order;
mod order_analysis;
mod order_fulfillment;
mod order_result_processor;
mod order_side;
mod order_type;
mod portfolio;
mod portfolio_monitor;
mod position;
#[cfg(all(test, feature = "postgres-test"))]
mod postgres_test;
mod price_tick_store;
mod prompt;
mod report_client;
mod reporter;
mod secret_store;
mod size_tick_store;
mod store;
mod tick;
mod tick_set;
mod tick_type;
mod time_in_force;
mod timer;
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
    broker_kind::{BrokerKind, BrokerKindError},
    cache::{Cache, CacheError, MemoryCache},
    chat_message::ChatMessage,
    chat_store::{ChatStore, TursoChatStore},
    contract::{Contract, ContractValue},
    contract_id::ContractId,
    contract_store::{ContractStore, TursoContractStore},
    currency::{Currency, CurrencyError},
    default_topology::default_topology,
    error::Error,
    external_order_store::{ExternalOrderStore, TursoExternalOrderStore},
    job::{JobError, PermanentJobProcessor, TransientJobProcessor},
    market_data::MarketData,
    market_data_history::MarketDataHistory,
    market_depth::{
        MarketDepth, MarketDepthLevel, MarketDepthOperation, MarketDepthSide, MarketDepthUpdate,
    },
    memory::Memory,
    memory_store::{MemoryStore, TursoMemoryStore},
    news_article::NewsArticle,
    news_store::{NewsStore, TursoNewsStore},
    order::{Order, OrderValue},
    order_analysis::OrderAnalysis,
    order_fulfillment::OrderFulfillment,
    order_result_processor::OrderResultProcessor,
    order_side::OrderSide,
    order_type::OrderType,
    portfolio::{Portfolio, PortfolioError},
    portfolio_monitor::PortfolioMonitor,
    position::Position,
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
    secret_store::{EnvironmentSecretStore, SecretError, SecretStore},
    size_tick_store::{SizeTickStore, TursoSizeTickStore},
    store::{StoreError, turso::run_turso_migrations},
    tick::Tick,
    tick_set::TickSet,
    tick_type::{TickType, TickTypeError},
    time_in_force::{TimeInForce, TimeInForceError},
    timer::{ClockTimer, Timer},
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

#[cfg(feature = "valkey")]
pub use self::cache::ValkeyCache;
#[cfg(feature = "claude")]
pub use self::{ai_client::ClaudeClient, ai_client_factory::ClaudeAiClientFactory};
#[cfg(feature = "aws")]
pub use self::{report_client::AwsReportClient, secret_store::AwsSecretStore};
