//! Mafty.

extern crate alloc;

pub mod broker_kind;
pub mod cache;
pub mod contract;
pub mod contract_id;
pub mod currency;
pub mod job;
pub mod market_data;
pub mod market_data_history;
pub mod market_depth;
pub mod news_article;
pub mod order;
pub mod order_analysis;
pub mod order_fulfillment;
pub mod order_side;
pub mod order_type;
pub mod portfolio;
pub mod position;
pub mod secret_store;
pub mod store;
pub mod tick;
pub mod tick_set;
pub mod tick_type;
pub mod time_in_force;
pub mod timer;

pub use self::{
    broker_kind::{BrokerKind, BrokerKindError},
    cache::{Cache, CacheError, MemoryCache},
    contract::{Contract, ContractValue},
    contract_id::ContractId,
    currency::{Currency, CurrencyError},
    job::{JobError, PermanentJobProcessor, TransientJobProcessor},
    market_data::MarketData,
    market_data_history::MarketDataHistory,
    market_depth::{
        MarketDepth, MarketDepthLevel, MarketDepthOperation, MarketDepthSide, MarketDepthUpdate,
    },
    news_article::NewsArticle,
    order::{Order, OrderValue},
    order_analysis::OrderAnalysis,
    order_fulfillment::OrderFulfillment,
    order_side::OrderSide,
    order_type::OrderType,
    portfolio::{Portfolio, PortfolioError},
    position::Position,
    secret_store::{EnvironmentSecretStore, SecretError, SecretStore},
    store::StoreError,
    tick::Tick,
    tick_set::TickSet,
    tick_type::{TickType, TickTypeError},
    time_in_force::{TimeInForce, TimeInForceError},
    timer::{ClockTimer, Timer},
};

#[cfg(feature = "valkey")]
pub use self::cache::ValkeyCache;
#[cfg(feature = "aws")]
pub use self::secret_store::AwsSecretStore;
#[cfg(any(test, feature = "test"))]
pub use self::timer::StubTimer;
