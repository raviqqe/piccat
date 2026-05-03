//! A stub broker client.

use super::{BrokerClient, BrokerClientError, ExternalOrder, OrderFulfillmentFuture};
use crate::{
    BrokerKind, Contract, ContractValue, Currency, Order, OrderAnalysis, OrderFulfillment,
    OrderType, OrderValue, Position, TickSet,
    broker_client::{OrderResultEntry, OrderResultStream},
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
    cancelled_orders: Mutex<Vec<String>>,
    analyzed_orders: Mutex<Vec<OrderValue>>,
    fulfillments: Mutex<VecDeque<Result<OrderFulfillment, BrokerClientError>>>,
    analyses: Mutex<VecDeque<Result<OrderAnalysis, BrokerClientError>>>,
    cancellations: Mutex<VecDeque<Result<(), BrokerClientError>>>,
    order_results: Mutex<VecDeque<Result<OrderResultEntry, BrokerClientError>>>,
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
            cancelled_orders: Default::default(),
            analyzed_orders: Default::default(),
            fulfillments: Default::default(),
            analyses: Default::default(),
            cancellations: Default::default(),
            order_results: Default::default(),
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

    /// Queues an analysis to resolve the next order analysis with.
    pub fn enqueue_analysis(mut self, analysis: Result<OrderAnalysis, BrokerClientError>) -> Self {
        self.analyses.get_mut().push_back(analysis);
        self
    }

    /// Queues a cancellation result for the next cancel request.
    pub fn enqueue_cancellation(mut self, result: Result<(), BrokerClientError>) -> Self {
        self.cancellations.get_mut().push_back(result);
        self
    }

    /// Queues a result to surface from the next call to
    /// [`BrokerClient::order_results`].
    pub fn enqueue_order_result(
        mut self,
        result: Result<OrderResultEntry, BrokerClientError>,
    ) -> Self {
        self.order_results.get_mut().push_back(result);
        self
    }

    pub async fn submitted_orders(&self) -> Vec<Order> {
        self.submitted_orders.lock().await.clone()
    }

    pub async fn cancelled_orders(&self) -> Vec<String> {
        self.cancelled_orders.lock().await.clone()
    }

    pub async fn analyzed_orders(&self) -> Vec<OrderValue> {
        self.analyzed_orders.lock().await.clone()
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

    async fn order_results(&self) -> Result<OrderResultStream, BrokerClientError> {
        let results = core::mem::take(&mut *self.order_results.lock().await);

        Ok(Box::pin(stream::iter(results)))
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
            .unwrap_or_else(|| Ok(default_fulfillment(order.r#type(), contract.currency())));

        Ok((
            ExternalOrder::new(
                format!("stub-{}", orders.len()),
                BrokerKind::Stub,
                Value::Null,
            ),
            Box::pin(async move { fulfillment }),
        ))
    }

    async fn cancel_order(&self, external_id: &str) -> Result<(), BrokerClientError> {
        self.cancelled_orders.lock().await.push(external_id.into());

        self.cancellations
            .lock()
            .await
            .pop_front()
            .unwrap_or(Ok(()))
    }

    async fn analyze_order(
        &self,
        order: &OrderValue,
        contract: &Contract,
    ) -> Result<OrderAnalysis, BrokerClientError> {
        self.analyzed_orders.lock().await.push(order.clone());

        self.analyses
            .lock()
            .await
            .pop_front()
            .unwrap_or_else(|| Ok(OrderAnalysis::new(Decimal::ZERO, contract.currency())))
    }
}

fn default_fulfillment(r#type: OrderType, currency: Currency) -> OrderFulfillment {
    OrderFulfillment::new(
        match r#type {
            OrderType::Limit { price } => price,
            OrderType::Market => Decimal::ZERO,
        },
        Decimal::ZERO,
        currency,
    )
}
