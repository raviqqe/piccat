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
mod currency;
mod error;
pub mod health_check;
mod job_processor;
mod market_data;
mod order;
mod order_fulfillment;
mod order_side;
mod order_type;
mod order_value;
mod portfolio;
mod position;
#[cfg(all(test, feature = "postgres-test"))]
mod postgres_test;
mod price_tick_store;
mod prompt;
mod secret_store;
mod size_tick_store;
mod store;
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
    contract_store::{ContractStore, TursoContractStore},
    contract_value::ContractValue,
    currency::{Currency, CurrencyError},
    error::Error,
    job_processor::{JobProcessor, JobProcessorError},
    market_data::MarketData,
    order::Order,
    order_fulfillment::OrderFulfillment,
    order_side::OrderSide,
    order_type::OrderType,
    order_value::OrderValue,
    portfolio::Portfolio,
    position::Position,
    price_tick_store::{PriceTickStore, TursoPriceTickStore},
    prompt::build_system_prompt,
    secret_store::{EnvironmentSecretStore, SecretError, SecretStore},
    size_tick_store::{SizeTickStore, TursoSizeTickStore},
    store::{StoreError, turso::run_turso_migrations},
    tick::Tick,
    tick_type::TickType,
    tick_value::TickValue,
    timer::{ClockTimer, Timer},
    tool::{OrderResultOutput, ToolCall, ToolError, ToolInput, ToolOutput},
    tool_executor::{ToolExecutor, ToolExecutorConfig},
    trade_store::{TradeStore, TursoTradeStore},
};

#[cfg(feature = "postgres")]
pub use self::{
    contract_store::PostgresContractStore, price_tick_store::PostgresPriceTickStore,
    size_tick_store::PostgresSizeTickStore, trade_store::PostgresTradeStore,
};

#[cfg(feature = "valkey")]
pub use self::cache::ValkeyCache;
#[cfg(feature = "aws")]
pub use self::secret_store::AwsSecretStore;
