//! A broker client.

mod error;
mod interactive_brokers;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubBrokerClient;
pub use self::{error::BrokerClientError, interactive_brokers::InteractiveBrokersBrokerClient};
use crate::{Order, OrderFulfillment, Portfolio, Tick};
use async_trait::async_trait;
use core::pin::Pin;
use futures::Stream;

/// A broker client.
#[async_trait]
pub trait BrokerClient {
    /// Returns a portfolio.
    async fn portfolio(&self) -> Result<Portfolio, BrokerClientError>;

    /// Subscribes to market data for a symbol.
    async fn subscribe_market_data(
        &self,
        symbol: &str,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<Tick, BrokerClientError>> + Send>>,
        BrokerClientError,
    >;

    /// Submits an order.
    async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerClientError>;
}
