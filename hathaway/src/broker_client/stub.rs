//! A stub broker client.

use super::{BrokerClient, BrokerClientError, ExternalOrder};
use crate::{BrokerKind, Contract, ContractValue, Currency, Order, Position, TickSet};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::{
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering},
};
use futures::{Stream, stream};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubBrokerClient {
    cash: BTreeMap<Currency, Decimal>,
    positions: BTreeMap<ContractValue, Position>,
    ticks: Vec<TickSet>,
    submitted_orders: Mutex<Vec<Order>>,
    subscription_count: AtomicUsize,
}

impl StubBrokerClient {
    pub fn new(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
        ticks: Vec<TickSet>,
    ) -> Self {
        Self {
            cash,
            positions,
            ticks,
            submitted_orders: Default::default(),
            subscription_count: Default::default(),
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
    fn kind(&self) -> BrokerKind {
        BrokerKind::Stub
    }

    fn paper(&self) -> bool {
        false
    }

    async fn contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, BrokerClientError> {
        Ok(vec![ContractValue::new(
            symbol.into(),
            currency,
            exchange.unwrap_or("SMART").into(),
        )])
    }

    async fn cash(&self) -> Result<BTreeMap<Currency, Decimal>, BrokerClientError> {
        Ok(self.cash.clone())
    }

    async fn positions(&self) -> Result<BTreeMap<ContractValue, Position>, BrokerClientError> {
        Ok(self.positions.clone())
    }

    async fn subscribe_market_data(
        &self,
        _contract: &Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<TickSet, BrokerClientError>> + Send>>,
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
    ) -> Result<ExternalOrder, BrokerClientError> {
        let mut orders = self.submitted_orders.lock().await;
        orders.push(order.clone());

        Ok(ExternalOrder::new(
            format!("stub-{}", orders.len()),
            Value::Null,
        ))
    }
}
