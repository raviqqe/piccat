#![doc = include_str!("../README.md")]
#![cfg_attr(all(doc, not(doctest)), feature(doc_cfg))]

extern crate alloc;

mod bar;
mod bar_interval;
mod broker_kind;
mod cache;
mod contract;
mod contract_id;
mod currency;
mod execution;
pub mod health_check;
mod job;
mod market_data;
mod market_data_history;
mod market_depth;
mod money;
mod news_article;
mod order;
mod order_analysis;
mod order_event;
mod order_fulfillment;
mod order_outcome;
mod order_status;
mod portfolio;
mod position;
mod public_key;
mod risk_limit;
mod secret_store;
mod signer;
pub mod store;
mod telemetry;
#[cfg(any(test, feature = "test"))]
pub mod test;
mod tick;
mod tick_set;
mod tick_type;
mod timer;
mod trading_day;

pub use self::{
    bar::Bar,
    bar_interval::{BarInterval, BarIntervalError},
    broker_kind::{BrokerKind, BrokerKindError},
    cache::{Cache, CacheError, MemoryCache},
    contract::{Contract, ContractValue, PriceIncrement},
    contract_id::ContractId,
    currency::{Currency, CurrencyError},
    execution::{Execution, ExecutionCommission},
    job::{JobError, PermanentJobProcessor, TransientJobProcessor},
    market_data::MarketData,
    market_data_history::MarketDataHistory,
    market_depth::{
        MarketDepth, MarketDepthEvent, MarketDepthLevel, MarketDepthOperation, MarketDepthSide,
        MarketDepthUpdate,
    },
    money::Money,
    news_article::NewsArticle,
    order::{Order, OrderSide, OrderType, OrderValue, TimeInForce, TimeInForceError},
    order_analysis::OrderAnalysis,
    order_event::{OrderEvent, OrderEventKind, OrderEventKindError, OrderEventValue},
    order_fulfillment::OrderFulfillment,
    order_outcome::OrderOutcome,
    order_status::OrderStatus,
    portfolio::{Portfolio, PortfolioError},
    position::Position,
    public_key::{KeyAlgorithm, PublicKey, PublicKeyError},
    risk_limit::{RiskLimit, RiskLimitError},
    secret_store::{EnvironmentSecretStore, SecretError, SecretStore},
    signer::{LocalSigner, Signer, SignerError},
    store::StoreError,
    telemetry::initialize_tracing,
    tick::Tick,
    tick_set::TickSet,
    tick_type::{TickType, TickTypeError},
    timer::{ClockTimer, Timer},
    trading_day::{TradingDay, TradingSession},
};

#[cfg(any(test, feature = "test"))]
pub use self::cache::StubCache;
#[cfg(feature = "valkey")]
pub use self::cache::ValkeyCache;
#[cfg(feature = "aws")]
pub use self::secret_store::AwsSecretStore;
#[cfg(feature = "aws")]
pub use self::signer::AwsKmsSigner;
#[cfg(any(test, feature = "test"))]
pub use self::signer::StubSigner;
#[cfg(feature = "otel")]
pub use self::telemetry::initialize_opentelemetry;
#[cfg(any(test, feature = "test"))]
pub use self::timer::StubTimer;
