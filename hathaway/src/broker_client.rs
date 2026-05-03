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
use crate::{
    Contract, ContractValue, Currency, Order, OrderAnalysis, OrderFulfillment, OrderValue,
    Position, TickSet,
};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::{future::Future, pin::Pin};
use futures::Stream;
use rust_decimal::Decimal;

/// A future of an order fulfillment.
pub type OrderFulfillmentFuture =
    Pin<Box<dyn Future<Output = Result<OrderFulfillment, BrokerClientError>> + Send>>;

/// An order result entry.
pub type OrderResultEntry = (String, Result<OrderFulfillment, String>);

/// A stream of order results.
pub type OrderResultStream =
    Pin<Box<dyn Stream<Item = Result<OrderResultEntry, BrokerClientError>> + Send>>;

/// A broker client.
#[async_trait]
pub trait BrokerClient {
    /// Returns `true` if the account is a paper account.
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
    ) -> Result<(ExternalOrder, OrderFulfillmentFuture), BrokerClientError>;

    /// Returns order results.
    async fn order_results(&self) -> Result<OrderResultStream, BrokerClientError>;

    /// Cancels an order.
    async fn cancel_order(&self, external_id: &str) -> Result<(), BrokerClientError>;

    /// Analyzes an order.
    async fn analyze_order(
        &self,
        order: &OrderValue,
        contract: &Contract,
    ) -> Result<OrderAnalysis, BrokerClientError>;
}
