#![doc = include_str!("../README.md")]
#![cfg_attr(all(doc, not(doctest)), feature(doc_cfg))]

extern crate alloc;

mod account_store;
mod bar_builder;
mod bar_calculator;
mod bar_store;
mod broad_news_subscriber;
mod broker;
mod broker_client;
mod contract_news_provider;
mod contract_store;
mod external_broker_client;
mod external_order_store;
mod grpc;
mod market_data_provider;
mod market_depth_provider;
mod news_store;
mod order_attributes;
mod order_result_processor;
#[cfg(all(test, feature = "postgres-test"))]
mod postgres_test;
mod price_tick_store;
mod size_tick_store;
mod store;
#[cfg(any(test, feature = "test"))]
mod stub_broker_client;
mod subscription;
mod subscription_monitor;
mod subscription_store;
#[cfg(test)]
mod test;
mod trade_store;

#[cfg(any(test, feature = "test"))]
pub use self::stub_broker_client::StubBrokerClient;
#[cfg(feature = "postgres")]
pub use self::{
    account_store::PostgresAccountStore, bar_store::PostgresBarStore,
    contract_store::PostgresContractStore, external_order_store::PostgresExternalOrderStore,
    news_store::PostgresNewsStore, price_tick_store::PostgresPriceTickStore,
    size_tick_store::PostgresSizeTickStore, store::postgres::run_postgres_migrations,
    subscription_store::PostgresSubscriptionStore, trade_store::PostgresTradeStore,
};
pub use self::{
    account_store::TursoAccountStore,
    bar_calculator::BarCalculator,
    bar_store::TursoBarStore,
    broad_news_subscriber::{BroadNewsSubscriber, BroadNewsSubscriptionError},
    broker::{Broker, BrokerError},
    broker_client::{BrokerClient, ClientError},
    contract_news_provider::{ContractNewsError, ContractNewsProvider},
    contract_store::TursoContractStore,
    external_broker_client::InteractiveBrokersExternalBrokerClient,
    external_order_store::TursoExternalOrderStore,
    grpc::{
        BrokerService, BrokerServiceServer, DecodeError, EncodeError, GrpcBrokerClient,
        GrpcBrokerClientArguments, MetricsLayer,
    },
    market_data_provider::{MarketDataError, MarketDataProvider},
    market_depth_provider::{MarketDepthError, MarketDepthProvider},
    news_store::TursoNewsStore,
    order_result_processor::{OrderResultProcessor, OrderResultProcessorError},
    price_tick_store::TursoPriceTickStore,
    size_tick_store::TursoSizeTickStore,
    store::turso::run_turso_migrations,
    subscription_monitor::{SubscriptionMonitor, SubscriptionMonitorError},
    subscription_store::TursoSubscriptionStore,
    trade_store::TursoTradeStore,
};
