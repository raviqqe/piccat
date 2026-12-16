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
pub mod health_check;
mod job;
mod market_data;
mod market_data_history;
mod market_depth;
mod news_article;
mod order;
mod order_analysis;
mod order_fulfillment;
mod portfolio;
mod position;
mod risk_limit;
mod secret_store;
pub mod store;
mod telemetry;
mod tick;
mod tick_set;
mod tick_type;
mod timer;

pub use self::{
    bar::Bar,
    bar_interval::{BarInterval, BarIntervalError},
    broker_kind::{BrokerKind, BrokerKindError},
    cache::{Cache, CacheError, MemoryCache},
    contract::{Contract, ContractValue},
    contract_id::ContractId,
    currency::{Currency, CurrencyError},
    job::{JobError, PermanentJobProcessor, TransientJobProcessor},
    market_data::MarketData,
    market_data_history::MarketDataHistory,
    market_depth::{
        MarketDepth, MarketDepthEvent, MarketDepthLevel, MarketDepthOperation, MarketDepthSide,
        MarketDepthUpdate,
    },
    news_article::NewsArticle,
    order::{Order, OrderSide, OrderType, OrderValue, TimeInForce, TimeInForceError},
    order_analysis::OrderAnalysis,
    order_fulfillment::OrderFulfillment,
    portfolio::{Portfolio, PortfolioError},
    position::Position,
    risk_limit::{RiskLimit, RiskLimitError},
    secret_store::{EnvironmentSecretStore, SecretError, SecretStore},
    store::StoreError,
    telemetry::initialize_tracing,
    tick::Tick,
    tick_set::TickSet,
    tick_type::{TickType, TickTypeError},
    timer::{ClockTimer, Timer},
};

#[cfg(any(test, feature = "test"))]
pub use self::cache::StubCache;
#[cfg(feature = "valkey")]
pub use self::cache::ValkeyCache;
#[cfg(feature = "aws")]
pub use self::secret_store::AwsSecretStore;
#[cfg(feature = "otel")]
pub use self::telemetry::initialize_opentelemetry;
#[cfg(any(test, feature = "test"))]
pub use self::timer::StubTimer;

// A dependency of Turso needs its `std` feature to build on nightly Rust, which docs.rs uses.
// See https://github.com/tursodatabase/turso/issues/10218.
use branches as _;
