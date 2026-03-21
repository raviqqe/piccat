//! A stub broker.

use super::BrokerError;
use crate::{MarketData, Order, OrderFulfillment, OrderType, Portfolio, broker::BrokerClient};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubBrokerClient {
    portfolio: Portfolio,
    market_data: Vec<MarketData>,
    submitted_orders: Mutex<Vec<Order>>,
}

impl StubBrokerClient {
    pub fn new(portfolio: Portfolio, market_data: Vec<MarketData>) -> Self {
        Self {
            portfolio,
            market_data,
            submitted_orders: Mutex::new(vec![]),
        }
    }

    pub async fn submitted_orders(&self) -> Vec<Order> {
        self.submitted_orders.lock().await.clone()
    }
}

#[async_trait]
impl BrokerClient for StubBrokerClient {
    async fn portfolio(&self) -> Result<Portfolio, BrokerError> {
        Ok(self.portfolio.clone())
    }

    async fn market_data(&self, _symbols: &[String]) -> Result<Vec<MarketData>, BrokerError> {
        Ok(self.market_data.clone())
    }

    async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerError> {
        self.submitted_orders.lock().await.push(order.clone());

        Ok(OrderFulfillment::new(match order.r#type() {
            OrderType::Limit { price } => price,
            OrderType::Market => rust_decimal::Decimal::ZERO,
        }))
    }
}
