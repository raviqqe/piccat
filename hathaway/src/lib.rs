//! Hathaway.

extern crate alloc;

mod agent;
mod ai_client;
mod broker;
mod broker_client;
mod cache;
mod contract;
mod contract_id;
mod contract_store;
mod contract_value;
mod error;
pub mod health_check;
mod job_processor;
mod market_data;
mod order;
mod order_fulfillment;
mod order_side;
mod order_submission;
mod order_type;
mod order_value;
mod portfolio;
mod position;
mod price_tick_store;
mod prompt;
mod secret_store;
mod size_tick_store;
mod tick;
mod tick_type;
mod tick_value;
mod timer;
mod tool;
mod tool_executor;
mod trade_store;

pub use self::{
    agent::{Agent, AgentConfig},
    ai_client::{
        AiClient, AiClientError, JsonAiClient, JsonAiClientAdapter, JsonToolInput, JsonToolOutput,
        OpenaiClient,
    },
    broker::{Broker, BrokerError},
    broker_client::{BrokerClient, BrokerClientError, InteractiveBrokersBrokerClient},
    cache::{Cache, CacheError, MemoryCache},
    contract::Contract,
    contract_id::ContractId,
    contract_store::{ContractStore, PostgresContractStore},
    contract_value::ContractValue,
    error::Error,
    job_processor::{JobProcessor, JobProcessorError},
    market_data::MarketData,
    order::Order,
    order_fulfillment::OrderFulfillment,
    order_side::OrderSide,
    order_submission::OrderSubmission,
    order_type::OrderType,
    order_value::OrderValue,
    portfolio::Portfolio,
    position::Position,
    price_tick_store::{PostgresPriceTickStore, PriceTickStore},
    prompt::build_system_prompt,
    secret_store::{EnvironmentSecretStore, SecretError, SecretStore},
    size_tick_store::{PostgresSizeTickStore, SizeTickStore},
    tick::Tick,
    tick_type::TickType,
    tick_value::TickValue,
    timer::{ClockTimer, Timer},
    tool::{OrderStatusOutput, ToolError, ToolInput, ToolInputValue, ToolOutput, ToolOutputValue},
    tool_executor::{ToolExecutor, ToolExecutorConfig},
    trade_store::{PostgresTradeStore, StoreError, TradeStore},
};

#[cfg(feature = "valkey")]
pub use self::cache::ValkeyCache;
#[cfg(feature = "aws")]
pub use self::secret_store::AwsSecretStore;
