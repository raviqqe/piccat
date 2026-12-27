#![doc = include_str!("../README.md")]
#![cfg_attr(all(doc, not(doctest)), feature(doc_cfg))]

extern crate alloc;

mod account_store;
mod bar_builder;
mod bar_calculator;
mod bar_store;
mod broker;
mod broker_client;
mod client_id;
mod client_list;
mod contract_lock_set;
mod contract_news_provider;
mod contract_store;
mod external_broker_client;
mod external_order_store;
pub mod grpc;
mod market_data_provider;
mod market_depth_provider;
mod news_store;
mod news_subscriber;
mod order_result_processor;
#[cfg(all(test, feature = "postgres-test"))]
mod postgres_test;
mod price_tick_store;
mod public_key;
mod shared_subscription_map;
mod signer;
mod size_tick_store;
mod store;
mod subscription;
mod subscription_monitor;
mod subscription_store;
mod telemetry;
#[cfg(test)]
mod test;
mod trade_store;

#[cfg(any(test, feature = "test"))]
pub use self::broker_client::StubBrokerClient;
#[cfg(feature = "aws")]
pub use self::signer::KmsSigner;
#[cfg(test)]
pub(crate) use self::signer::StubSigner;
pub use self::{
    account_store::AccountStore,
    bar_calculator::BarCalculator,
    bar_store::BarStore,
    broker::{Broker, BrokerError},
    broker_client::{BrokerClient, ClientError},
    client_id::{ClientId, ClientIdError},
    client_list::{Client, ClientList, ClientListError},
    contract_news_provider::{ContractNewsError, ContractNewsProvider},
    contract_store::ContractStore,
    external_broker_client::InteractiveBrokersExternalBrokerClient,
    external_order_store::ExternalOrderStore,
    market_data_provider::{MarketDataError, MarketDataProvider},
    market_depth_provider::{MarketDepthError, MarketDepthProvider},
    news_store::NewsStore,
    news_subscriber::{NewsSubscriber, NewsSubscriptionError},
    order_result_processor::{OrderResultProcessor, OrderResultProcessorError},
    price_tick_store::PriceTickStore,
    public_key::{KeyAlgorithm, PublicKey, PublicKeyError},
    signer::{LocalSigner, Signer, SignerError},
    size_tick_store::SizeTickStore,
    subscription_monitor::{SubscriptionMonitor, SubscriptionMonitorError},
    subscription_store::SubscriptionStore,
    trade_store::{OrderSubmission, TradeStore},
};
#[cfg(feature = "postgres")]
pub use self::{
    account_store::PostgresAccountStore, bar_store::PostgresBarStore,
    contract_store::PostgresContractStore, external_order_store::PostgresExternalOrderStore,
    news_store::PostgresNewsStore, price_tick_store::PostgresPriceTickStore,
    size_tick_store::PostgresSizeTickStore, store::postgres::run_postgres_migrations,
    subscription_store::PostgresSubscriptionStore, trade_store::PostgresTradeStore,
};
#[cfg(any(test, feature = "turso"))]
pub use self::{
    account_store::TursoAccountStore, bar_store::TursoBarStore, contract_store::TursoContractStore,
    external_order_store::TursoExternalOrderStore, news_store::TursoNewsStore,
    price_tick_store::TursoPriceTickStore, size_tick_store::TursoSizeTickStore,
    store::turso::run_turso_migrations, subscription_store::TursoSubscriptionStore,
    trade_store::TursoTradeStore,
};
