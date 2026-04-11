//! A broker client.

mod error;
mod interactive_brokers;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubBrokerClient;
pub use self::{error::BrokerClientError, interactive_brokers::InteractiveBrokersBrokerClient};
use crate::{Contract, ContractValue, Currency, Order, OrderFulfillment, Position, Tick};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::pin::Pin;
use futures::Stream;
use rust_decimal::Decimal;

/// A broker client.
#[async_trait]
pub trait BrokerClient {
    /// Returns a contract.
    async fn get_contract(
        &self,
        symbol: &str,
        currency: Currency,
    ) -> Result<ContractValue, BrokerClientError>;

    /// Returns cash balances by currency.
    async fn cash(&self) -> Result<BTreeMap<Currency, Decimal>, BrokerClientError>;

    /// Returns positions held for the given contracts.
    async fn positions(&self, contracts: &[Contract]) -> Result<Vec<Position>, BrokerClientError>;

    /// Subscribes to market data.
    async fn subscribe_market_data(
        &self,
        contract: &Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<Tick, BrokerClientError>> + Send>>,
        BrokerClientError,
    >;

    /// Submits an order.
    async fn submit_order(
        &self,
        order: &Order,
        contract: &Contract,
    ) -> Result<OrderFulfillment, BrokerClientError>;
}
