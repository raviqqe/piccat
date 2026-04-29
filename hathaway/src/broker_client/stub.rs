//! A stub broker client.

use super::{BrokerClient, BrokerClientError, ExternalOrder, OrderFulfillmentFuture};
use crate::{
    BrokerKind, Contract, ContractValue, Currency, Order, OrderFulfillment, OrderType, Position,
    TickSet,
};
use alloc::collections::{BTreeMap, VecDeque};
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
    fulfillments: Mutex<VecDeque<Result<OrderFulfillment, BrokerClientError>>>,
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
            fulfillments: Default::default(),
            subscription_count: Default::default(),
        }
    }

    /// Queues a fulfillment to resolve the next order submission with.
    pub fn enqueue_fulfillment(
        mut self,
        fulfillment: Result<OrderFulfillment, BrokerClientError>,
    ) -> Self {
        self.fulfillments.get_mut().push_back(fulfillment);
        self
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
        contract: &Contract,
    ) -> Result<(ExternalOrder, OrderFulfillmentFuture), BrokerClientError> {
        let mut orders = self.submitted_orders.lock().await;
        orders.push(order.clone());

        let fulfillment = self
            .fulfillments
            .lock()
            .await
            .pop_front()
            .unwrap_or_else(|| {
                Ok(OrderFulfillment::new(
                    match order.r#type() {
                        OrderType::Limit { price } => price,
                        OrderType::Market => Decimal::ZERO,
                    },
                    Decimal::ZERO,
                    contract.currency(),
                ))
            });

        Ok((
            ExternalOrder::new(
                format!("stub-{}", orders.len()),
                BrokerKind::Stub,
                Value::Null,
            ),
            Box::pin(async move { fulfillment }),
        ))
    }
}
