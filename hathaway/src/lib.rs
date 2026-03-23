//! Hathaway, the AI-powered stock and ETF trading agent.

extern crate alloc;

mod agent;
mod ai_client;
mod asset;
mod broker_client;
mod cache;
mod decision;
mod error;
mod fundamentals;
mod market_data;
mod order;
mod order_fulfillment;
mod order_side;
mod order_submission;
mod order_type;
mod portfolio;
mod position;
mod prompt;
mod secret_store;
mod timer;
mod trade_action;
mod trade_decision;
mod trade_store;

pub use self::{
    agent::{AgentConfig, TradingAgent},
    ai_client::{AiClient, AiError, OpenAiClient},
    asset::Asset,
    broker_client::{BrokerClient, BrokerError, InteractiveBrokersBrokerClient},
    cache::{Cache, CacheError, MemoryCache},
    decision::Decision,
    error::Error,
    fundamentals::Fundamentals,
    market_data::MarketData,
    order::Order,
    order_fulfillment::OrderFulfillment,
    order_side::OrderSide,
    order_submission::OrderSubmission,
    order_type::OrderType,
    portfolio::Portfolio,
    position::Position,
    prompt::build_system_prompt,
    secret_store::{EnvironmentSecretStore, SecretError, SecretStore},
    timer::{ClockTimer, Timer},
    trade_action::TradeAction,
    trade_decision::TradeDecision,
    trade_store::{PostgresTradeStore, StoreError, TradeStore},
};

#[cfg(feature = "valkey")]
pub use self::cache::ValkeyCache;
#[cfg(feature = "aws")]
pub use self::secret_store::AwsSecretStore;
