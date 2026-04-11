//! A stub broker client.

use super::{BrokerClient, BrokerClientError};
use crate::{
    Contract, ContractValue, Currency, Order, OrderFulfillment, OrderType, Portfolio, Position,
    Tick,
};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::{
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering},
};
use futures::{Stream, stream};
use rust_decimal::Decimal;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubBrokerClient {
    portfolio: Portfolio,
    ticks: Vec<Tick>,
    submitted_orders: Mutex<Vec<Order>>,
    subscription_count: AtomicUsize,
}

impl StubBrokerClient {
    pub fn new(portfolio: Portfolio, ticks: Vec<Tick>) -> Self {
        Self {
            portfolio,
            ticks,
            submitted_orders: Mutex::new(vec![]),
            subscription_count: AtomicUsize::new(0),
        }
    }

    pub async fn submitted_orders(&self) -> Vec<Order> {
        self.submitted_orders.lock().await.clone()
    }

    pub fn subscription_count(&self) -> usize {
        self.subscription_count.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl BrokerClient for StubBrokerClient {
    async fn get_contract(
        &self,
        symbol: &str,
        currency: Currency,
    ) -> Result<ContractValue, BrokerClientError> {
        Ok(ContractValue::new(symbol.into(), currency, "SMART".into()))
    }

    async fn cash(&self) -> Result<BTreeMap<Currency, Decimal>, BrokerClientError> {
        Ok(self.portfolio.cash().clone())
    }

    async fn positions(&self, _contracts: &[Contract]) -> Result<Vec<Position>, BrokerClientError> {
        Ok(self.portfolio.positions().values().cloned().collect())
    }

    async fn subscribe_market_data(
        &self,
        _contract: &Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<Tick, BrokerClientError>> + Send>>,
        BrokerClientError,
    > {
        self.subscription_count.fetch_add(1, Ordering::Relaxed);

        Ok(Box::pin(stream::iter(
            self.ticks.clone().into_iter().map(Ok),
        )))
    }

    async fn submit_order(
        &self,
        order: &Order,
        _contract: &Contract,
    ) -> Result<OrderFulfillment, BrokerClientError> {
        self.submitted_orders.lock().await.push(order.clone());

        Ok(OrderFulfillment::new(match order.r#type() {
            OrderType::Limit { price } => price,
            OrderType::Market => Decimal::ZERO,
        }))
    }
}
