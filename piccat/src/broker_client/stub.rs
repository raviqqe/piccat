//! A stub broker client.

use super::{BrokerClient, ClientError};
use alloc::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};
use async_trait::async_trait;
use core::time::Duration;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use jiff::Timestamp;
use piccat_core::{
    Bar, Contract, ContractId, Currency, MarketData, MarketDataHistory, MarketDepth, NewsArticle,
    Order, OrderAnalysis, OrderEvent, OrderOutcome, OrderStatus, OrderValue, Portfolio, TickType,
    TradingDay,
};
use tokio::sync::Mutex;
use tonic::Status;
use uuid::Uuid;

type BarStream = BoxStream<'static, Result<Bar, ClientError>>;
type OrderEventStream = BoxStream<'static, Result<OrderEvent, ClientError>>;

/// A stub broker client.
#[derive(Default)]
pub struct StubBrokerClient {
    paper: bool,
    contracts: Vec<Contract>,
    subscribed_contract_ids: BTreeSet<ContractId>,
    subscribed_depth_contract_ids: BTreeSet<ContractId>,
    subscribed_news_contract_ids: BTreeSet<ContractId>,
    portfolio: Option<Portfolio>,
    analysis: Option<OrderAnalysis>,
    analysis_error: Option<String>,
    pending_orders: Vec<Order>,
    order_outcomes: Vec<(Order, OrderOutcome)>,
    order_event_streams: Mutex<VecDeque<Result<OrderEventStream, Status>>>,
    cancel_order_error: Option<Status>,
    news_articles: Vec<NewsArticle>,
    contract_news_articles: BTreeMap<ContractId, Vec<NewsArticle>>,
    market_data: BTreeMap<ContractId, MarketData>,
    market_data_history: BTreeMap<ContractId, MarketDataHistory>,
    bars: BTreeMap<ContractId, Vec<Bar>>,
    bar_streams: Mutex<VecDeque<Result<BarStream, Status>>>,
    market_depth: BTreeMap<ContractId, MarketDepth>,
    submitted_order: Option<Order>,
    subscribe_market_data_requests: Arc<Mutex<Vec<BTreeSet<ContractId>>>>,
    stream_bars_requests: Arc<Mutex<Vec<(ContractId, Duration, Timestamp)>>>,
    submit_order_requests: Arc<Mutex<Vec<(OrderValue, String)>>>,
    stream_order_events_requests: Arc<Mutex<Vec<Option<u64>>>>,
    cancel_order_requests: Arc<Mutex<Vec<Uuid>>>,
}

impl StubBrokerClient {
    /// Creates a stub broker client.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets whether an account is a paper account.
    pub const fn with_paper(mut self, paper: bool) -> Self {
        self.paper = paper;
        self
    }

    /// Sets contracts.
    pub fn with_contracts(mut self, contracts: Vec<Contract>) -> Self {
        self.contracts = contracts;
        self
    }

    /// Sets subscribed contract IDs.
    pub fn with_subscribed_contracts(mut self, contract_ids: BTreeSet<ContractId>) -> Self {
        self.subscribed_contract_ids = contract_ids;
        self
    }

    /// Sets contract IDs with active market depth subscriptions.
    pub fn with_subscribed_depth_contracts(mut self, contract_ids: BTreeSet<ContractId>) -> Self {
        self.subscribed_depth_contract_ids = contract_ids;
        self
    }

    /// Sets contract IDs with active news subscriptions.
    pub fn with_subscribed_news_contracts(mut self, contract_ids: BTreeSet<ContractId>) -> Self {
        self.subscribed_news_contract_ids = contract_ids;
        self
    }

    /// Sets the portfolio.
    pub fn with_portfolio(mut self, portfolio: Portfolio) -> Self {
        self.portfolio = Some(portfolio);
        self
    }

    /// Sets an order analysis.
    pub const fn with_analysis(mut self, analysis: OrderAnalysis) -> Self {
        self.analysis = Some(analysis);
        self
    }

    /// Sets an order analysis failure message.
    pub fn with_analysis_error(mut self, message: impl Into<String>) -> Self {
        self.analysis_error = Some(message.into());
        self
    }

    /// Sets pending orders.
    pub fn with_pending_orders(mut self, orders: Vec<Order>) -> Self {
        self.pending_orders = orders;
        self
    }

    /// Sets order outcomes.
    pub fn with_order_outcomes(mut self, order_outcomes: Vec<(Order, OrderOutcome)>) -> Self {
        self.order_outcomes = order_outcomes;
        self
    }

    /// Sets results of opening order event streams, used in order before silent streams.
    pub fn with_order_event_streams(
        mut self,
        streams: Vec<Result<OrderEventStream, Status>>,
    ) -> Self {
        self.order_event_streams = Mutex::new(streams.into());
        self
    }

    /// Sets an order cancellation error.
    pub fn with_cancel_order_error(mut self, status: Status) -> Self {
        self.cancel_order_error = Some(status);
        self
    }

    /// Sets news articles.
    pub fn with_news_articles(mut self, news_articles: Vec<NewsArticle>) -> Self {
        self.news_articles = news_articles;
        self
    }

    /// Sets news articles for a contract.
    pub fn with_contract_news_articles(
        mut self,
        contract_id: ContractId,
        articles: Vec<NewsArticle>,
    ) -> Self {
        self.contract_news_articles.insert(contract_id, articles);
        self
    }

    /// Sets market data for a contract.
    pub fn with_market_data(mut self, contract_id: ContractId, data: MarketData) -> Self {
        self.market_data.insert(contract_id, data);
        self
    }

    /// Sets market data history for a contract.
    pub fn with_market_data_history(
        mut self,
        contract_id: ContractId,
        history: MarketDataHistory,
    ) -> Self {
        self.market_data_history.insert(contract_id, history);
        self
    }

    /// Sets bars for a contract.
    pub fn with_bars(mut self, contract_id: ContractId, bars: Vec<Bar>) -> Self {
        self.bars.insert(contract_id, bars);
        self
    }

    /// Sets results of opening bar streams, used in order before falling back to configured bars.
    pub fn with_bar_streams(mut self, streams: Vec<Result<BarStream, Status>>) -> Self {
        self.bar_streams = Mutex::new(streams.into());
        self
    }

    /// Sets market depth for a contract.
    pub fn with_market_depth(mut self, contract_id: ContractId, depth: MarketDepth) -> Self {
        self.market_depth.insert(contract_id, depth);
        self
    }

    /// Sets a submitted order.
    pub const fn with_submitted_order(mut self, order: Order) -> Self {
        self.submitted_order = Some(order);
        self
    }

    /// Returns market data subscription requests.
    pub fn subscribe_market_data_requests(&self) -> Arc<Mutex<Vec<BTreeSet<ContractId>>>> {
        self.subscribe_market_data_requests.clone()
    }

    /// Returns bar stream requests.
    pub fn stream_bars_requests(&self) -> Arc<Mutex<Vec<(ContractId, Duration, Timestamp)>>> {
        self.stream_bars_requests.clone()
    }

    /// Returns order submission requests with their rationales.
    pub fn submit_order_requests(&self) -> Arc<Mutex<Vec<(OrderValue, String)>>> {
        self.submit_order_requests.clone()
    }

    /// Returns order event stream requests.
    pub fn stream_order_events_requests(&self) -> Arc<Mutex<Vec<Option<u64>>>> {
        self.stream_order_events_requests.clone()
    }

    /// Returns order cancellation requests.
    pub fn cancel_order_requests(&self) -> Arc<Mutex<Vec<Uuid>>> {
        self.cancel_order_requests.clone()
    }
}

fn not_configured(name: &str) -> ClientError {
    ClientError::Status(Status::not_found(format!("stub: {name} not configured")))
}

#[async_trait]
impl BrokerClient for StubBrokerClient {
    async fn paper(&self) -> Result<bool, ClientError> {
        Ok(self.paper)
    }

    async fn contract(&self, contract_id: ContractId) -> Result<Contract, ClientError> {
        self.contracts
            .iter()
            .find(|contract| contract.id() == contract_id)
            .cloned()
            .ok_or_else(|| not_configured("contract"))
    }

    async fn contracts(&self, ids: &[ContractId]) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .contracts
            .iter()
            .filter(|contract| ids.contains(&contract.id()))
            .cloned()
            .collect())
    }

    async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .contracts
            .iter()
            .filter(|contract| {
                contract.symbol() == symbol
                    && contract.currency() == currency
                    && exchange.is_none_or(|value| contract.exchange() == value)
            })
            .cloned()
            .collect())
    }

    async fn trading_days(&self, _contract_id: ContractId) -> Result<Vec<TradingDay>, ClientError> {
        Err(not_configured("trading days"))
    }

    async fn is_market_data_subscribed(
        &self,
        contract_id: ContractId,
    ) -> Result<bool, ClientError> {
        Ok(self.subscribed_contract_ids.contains(&contract_id))
    }

    async fn market_data_subscriptions(&self) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .contracts
            .iter()
            .filter(|contract| self.subscribed_contract_ids.contains(&contract.id()))
            .cloned()
            .collect())
    }

    async fn subscribe_market_data(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<(), ClientError> {
        self.subscribe_market_data_requests
            .lock()
            .await
            .push(contract_ids.clone());

        Ok(())
    }

    async fn unsubscribe_market_data(&self, contract_id: ContractId) -> Result<(), ClientError> {
        if self.subscribed_contract_ids.contains(&contract_id) {
            Ok(())
        } else {
            Err(ClientError::Status(Status::not_found(format!(
                "contract {contract_id} not subscribed"
            ))))
        }
    }

    async fn is_market_depth_subscribed(
        &self,
        contract_id: ContractId,
    ) -> Result<bool, ClientError> {
        Ok(self.subscribed_depth_contract_ids.contains(&contract_id))
    }

    async fn market_depth_subscriptions(&self) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .contracts
            .iter()
            .filter(|contract| self.subscribed_depth_contract_ids.contains(&contract.id()))
            .cloned()
            .collect())
    }

    async fn subscribe_market_depth(&self, _contract_id: ContractId) -> Result<(), ClientError> {
        Ok(())
    }

    async fn unsubscribe_market_depth(&self, contract_id: ContractId) -> Result<(), ClientError> {
        if self.subscribed_depth_contract_ids.contains(&contract_id) {
            Ok(())
        } else {
            Err(ClientError::Status(Status::not_found(format!(
                "contract {contract_id} not subscribed to market depth"
            ))))
        }
    }

    async fn news_articles(&self, since: Timestamp) -> Result<Vec<NewsArticle>, ClientError> {
        Ok(self
            .news_articles
            .iter()
            .filter(|article| article.time() >= since)
            .cloned()
            .collect())
    }

    async fn subscribe_contract_news(&self, _contract_id: ContractId) -> Result<(), ClientError> {
        Ok(())
    }

    async fn unsubscribe_contract_news(&self, contract_id: ContractId) -> Result<(), ClientError> {
        if self.subscribed_news_contract_ids.contains(&contract_id) {
            Ok(())
        } else {
            Err(ClientError::Status(Status::not_found(format!(
                "contract {contract_id} news not subscribed"
            ))))
        }
    }

    async fn contract_news_articles(
        &self,
        contract_id: ContractId,
        since: Timestamp,
    ) -> Result<Vec<NewsArticle>, ClientError> {
        if !self.subscribed_news_contract_ids.contains(&contract_id) {
            return Err(ClientError::Status(Status::not_found(format!(
                "contract {contract_id} news not subscribed"
            ))));
        }

        Ok(self
            .contract_news_articles
            .get(&contract_id)
            .into_iter()
            .flatten()
            .filter(|article| article.time() >= since)
            .cloned()
            .collect())
    }

    async fn portfolio(&self) -> Result<Portfolio, ClientError> {
        self.portfolio
            .clone()
            .ok_or_else(|| not_configured("portfolio"))
    }

    async fn market_data(&self, contract_id: ContractId) -> Result<MarketData, ClientError> {
        self.market_data
            .get(&contract_id)
            .cloned()
            .ok_or_else(|| not_configured("market data"))
    }

    async fn market_data_history(
        &self,
        contract_id: ContractId,
        _since: Timestamp,
        _price_tick_types: &[TickType],
        _size_tick_types: &[TickType],
    ) -> Result<MarketDataHistory, ClientError> {
        self.market_data_history
            .get(&contract_id)
            .cloned()
            .ok_or_else(|| not_configured("market data history"))
    }

    async fn latest_bar(
        &self,
        contract_id: ContractId,
        interval: Duration,
    ) -> Result<Option<Bar>, ClientError> {
        Ok(self
            .bars
            .get(&contract_id)
            .into_iter()
            .flatten()
            .filter(|bar| bar.interval() == interval)
            .max_by_key(|bar| bar.opened_at())
            .copied())
    }

    async fn bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
    ) -> Result<Vec<Bar>, ClientError> {
        Ok(self
            .bars
            .get(&contract_id)
            .into_iter()
            .flatten()
            .filter(|bar| bar.interval() == interval && bar.opened_at() >= since)
            .copied()
            .collect())
    }

    async fn stream_bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
    ) -> Result<BarStream, ClientError> {
        self.stream_bars_requests
            .lock()
            .await
            .push((contract_id, interval, since));

        if let Some(result) = self.bar_streams.lock().await.pop_front() {
            return Ok(result?);
        }

        Ok(stream::iter(
            self.bars(contract_id, interval, since)
                .await?
                .into_iter()
                .map(Ok),
        )
        .chain(stream::pending())
        .boxed())
    }

    async fn market_depth(&self, contract_id: ContractId) -> Result<MarketDepth, ClientError> {
        if !self.subscribed_depth_contract_ids.contains(&contract_id) {
            return Err(ClientError::Status(Status::not_found(format!(
                "contract {contract_id} not subscribed to market depth"
            ))));
        }

        Ok(self
            .market_depth
            .get(&contract_id)
            .cloned()
            .unwrap_or_else(|| MarketDepth::new(vec![], vec![], Timestamp::now())))
    }

    async fn submit_order(
        &self,
        order: &OrderValue,
        rationale: &str,
    ) -> Result<Order, ClientError> {
        self.submit_order_requests
            .lock()
            .await
            .push((order.clone(), rationale.into()));

        self.submitted_order
            .clone()
            .ok_or_else(|| not_configured("order submission"))
    }

    async fn order_outcome(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, OrderOutcome, Vec<OrderEvent>)>, ClientError> {
        if let Some(order) = self
            .pending_orders
            .iter()
            .find(|order| order.id() == order_id)
        {
            return Ok(Some((
                order.clone(),
                OrderOutcome::new(OrderStatus::Pending, None, None),
                vec![],
            )));
        }

        Ok(self
            .order_outcomes
            .iter()
            .find(|(order, _)| order.id() == order_id)
            .map(|(order, outcome)| (order.clone(), outcome.clone(), vec![])))
    }

    async fn order_outcomes(
        &self,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<(Order, OrderOutcome)>, ClientError> {
        Ok(self
            .order_outcomes
            .iter()
            .filter(|(order, _)| {
                let created_at = order.created_at();
                created_at >= from && created_at <= to
            })
            .cloned()
            .collect())
    }

    async fn stream_order_events(
        &self,
        after: Option<u64>,
    ) -> Result<OrderEventStream, ClientError> {
        self.stream_order_events_requests.lock().await.push(after);

        Ok(self
            .order_event_streams
            .lock()
            .await
            .pop_front()
            .transpose()?
            .unwrap_or_else(|| stream::pending().boxed()))
    }

    async fn cancel_order(&self, order_id: Uuid) -> Result<(), ClientError> {
        self.cancel_order_requests.lock().await.push(order_id);

        if let Some(status) = &self.cancel_order_error {
            return Err(ClientError::Status(status.clone()));
        }

        match self.order_outcome(order_id).await? {
            Some((_, outcome, _)) if outcome.status().is_final() => Err(ClientError::Status(
                Status::failed_precondition(format!("order {order_id} already completed")),
            )),
            Some(_) => Ok(()),
            None => Err(ClientError::Status(Status::not_found(format!(
                "order {order_id} not found"
            )))),
        }
    }

    async fn analyze_order(&self, _order: &OrderValue) -> Result<OrderAnalysis, ClientError> {
        if let Some(message) = &self.analysis_error {
            return Err(ClientError::Status(Status::failed_precondition(
                message.clone(),
            )));
        }

        self.analysis
            .clone()
            .ok_or_else(|| not_configured("order analysis"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{sample_fulfillment, sample_time};
    use futures::poll;
    use piccat_core::{OrderEventValue, OrderSide, OrderType, TimeInForce};
    use rust_decimal::Decimal;
    use tonic::Code;

    fn sample_order() -> Order {
        Order::new(
            Uuid::now_v7(),
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::ONE,
            TimeInForce::FillOrKill,
            sample_time(),
        )
    }

    mod order_outcome {
        use super::*;

        #[tokio::test]
        async fn return_pending_outcome_of_pending_order() {
            let order = sample_order();

            assert_eq!(
                StubBrokerClient::new()
                    .with_pending_orders(vec![order.clone()])
                    .order_outcome(order.id())
                    .await
                    .unwrap(),
                Some((
                    order,
                    OrderOutcome::new(OrderStatus::Pending, None, None),
                    vec![],
                )),
            );
        }

        #[tokio::test]
        async fn return_configured_outcome() {
            let order = sample_order();
            let outcome = || {
                OrderOutcome::new(
                    OrderStatus::Cancelled,
                    Some(sample_fulfillment()),
                    Some("cancelled".into()),
                )
            };

            assert_eq!(
                StubBrokerClient::new()
                    .with_order_outcomes(vec![(order.clone(), outcome())])
                    .order_outcome(order.id())
                    .await
                    .unwrap(),
                Some((order, outcome(), vec![])),
            );
        }

        #[tokio::test]
        async fn return_no_outcome_of_unknown_order() {
            assert_eq!(
                StubBrokerClient::new()
                    .order_outcome(Uuid::now_v7())
                    .await
                    .unwrap(),
                None,
            );
        }
    }

    mod cancel_order {
        use super::*;

        async fn cancel(client: StubBrokerClient, order_id: Uuid) -> Option<Code> {
            client
                .cancel_order(order_id)
                .await
                .err()
                .map(|error| match error {
                    ClientError::Status(status) => status.code(),
                    error => panic!("unexpected error: {error}"),
                })
        }

        #[tokio::test]
        async fn cancel_pending_order() {
            let order = sample_order();

            assert_eq!(
                cancel(
                    StubBrokerClient::new().with_pending_orders(vec![order.clone()]),
                    order.id(),
                )
                .await,
                None,
            );
        }

        #[tokio::test]
        async fn cancel_partially_filled_order() {
            let order = sample_order();

            assert_eq!(
                cancel(
                    StubBrokerClient::new().with_order_outcomes(vec![(
                        order.clone(),
                        OrderOutcome::new(
                            OrderStatus::PartiallyFilled,
                            Some(sample_fulfillment()),
                            None,
                        ),
                    )]),
                    order.id(),
                )
                .await,
                None,
            );
        }

        #[tokio::test]
        async fn reject_completed_order() {
            let order = sample_order();

            assert_eq!(
                cancel(
                    StubBrokerClient::new().with_order_outcomes(vec![(
                        order.clone(),
                        OrderOutcome::new(OrderStatus::Rejected, None, Some("rejected".into())),
                    )]),
                    order.id(),
                )
                .await,
                Some(Code::FailedPrecondition),
            );
        }

        #[tokio::test]
        async fn reject_unknown_order() {
            assert_eq!(
                cancel(StubBrokerClient::new(), Uuid::now_v7()).await,
                Some(Code::NotFound),
            );
        }
    }

    mod stream_order_events {
        use super::*;

        #[tokio::test]
        async fn stay_open_without_streams() {
            assert!(
                poll!(
                    StubBrokerClient::new()
                        .stream_order_events(None)
                        .await
                        .unwrap()
                        .next()
                )
                .is_pending()
            );
        }

        #[tokio::test]
        async fn use_streams_in_order() {
            let event = || {
                OrderEvent::new(
                    1,
                    Uuid::from_u128(1),
                    OrderEventValue::Acceptance,
                    sample_time(),
                )
            };
            let client = StubBrokerClient::new().with_order_event_streams(vec![
                Err(Status::unavailable("disconnected")),
                Ok(stream::iter([Ok(event())]).boxed()),
            ]);

            assert!(matches!(
                client.stream_order_events(None).await,
                Err(ClientError::Status(status)) if status.code() == Code::Unavailable
            ));
            assert_eq!(
                client
                    .stream_order_events(None)
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap(),
                event(),
            );
            assert!(poll!(client.stream_order_events(None).await.unwrap().next()).is_pending());
        }

        #[tokio::test]
        async fn record_requests() {
            let client = StubBrokerClient::new();

            for after in [None, Some(42)] {
                assert!(client.stream_order_events(after).await.is_ok());
            }

            assert_eq!(
                *client.stream_order_events_requests().lock().await,
                [None, Some(42)],
            );
        }
    }
}
