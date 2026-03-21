//! A broker.

mod error;
mod interactive_brokers;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubBrokerClient;
pub use self::{error::BrokerError, interactive_brokers::InteractiveBrokersBrokerClient};
use crate::{MarketData, Order, OrderFulfillment, Portfolio};
use async_trait::async_trait;

/// A broker that executes trades and provides market data.
#[async_trait]
pub trait BrokerClient {
    /// Returns the current portfolio state including cash and positions.
    async fn portfolio(&self) -> Result<Portfolio, BrokerError>;

    /// Fetches market data for the given ticker symbols.
    async fn market_data(&self, symbols: &[String]) -> Result<Vec<MarketData>, BrokerError>;

    /// Submits an order for execution.
    async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerError>;
}
