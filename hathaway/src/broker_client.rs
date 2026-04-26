//! A broker client.

mod error;
mod external_order;
mod interactive_brokers;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubBrokerClient;
pub use self::{
    error::BrokerClientError, external_order::ExternalOrder,
    interactive_brokers::InteractiveBrokersBrokerClient,
};
use crate::{BrokerKind, Contract, ContractValue, Currency, Order, Position, TickSet};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::pin::Pin;
use futures::Stream;
use rust_decimal::Decimal;

/// A broker client.
#[async_trait]
pub trait BrokerClient {
    /// Returns the kind of the broker.
    fn kind(&self) -> BrokerKind;

    /// Returns `true` if the account is a paper trading account.
    fn paper(&self) -> bool;

    /// Returns contracts.
    async fn contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, BrokerClientError>;

    /// Returns cash balances.
    async fn cash(&self) -> Result<BTreeMap<Currency, Decimal>, BrokerClientError>;

    /// Returns positions.
    async fn positions(&self) -> Result<BTreeMap<ContractValue, Position>, BrokerClientError>;

    /// Subscribes to market data.
    async fn subscribe_market_data(
        &self,
        contract: &Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<TickSet, BrokerClientError>> + Send>>,
        BrokerClientError,
    >;

    /// Submits an order.
    async fn submit_order(
        &self,
        order: &Order,
        contract: &Contract,
    ) -> Result<ExternalOrder, BrokerClientError>;
}
