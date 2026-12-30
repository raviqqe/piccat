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
    Order, OrderAnalysis, OrderFulfillment, OrderValue, Portfolio, TickType, TradingDay,
};
use tokio::sync::Mutex;
use tonic::Status;
use uuid::Uuid;

type BarStream = BoxStream<'static, Result<Bar, ClientError>>;
type OrderResultStream =
    BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), ClientError>>;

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
    order_results: Vec<(Order, Result<OrderFulfillment, String>)>,
    order_result_streams: Mutex<VecDeque<Result<OrderResultStream, Status>>>,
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
    submitted_order_ids: Arc<Mutex<Vec<Uuid>>>,
    stream_order_results_requests: Arc<Mutex<Vec<Timestamp>>>,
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

    /// Sets concluded order results.
    pub fn with_order_results(
        mut self,
        order_results: Vec<(Order, Result<OrderFulfillment, String>)>,
    ) -> Self {
        self.order_results = order_results;
        self
    }

    /// Sets results of opening order result streams, used in order before configured order results.
    pub fn with_order_result_streams(
        mut self,
        streams: Vec<Result<OrderResultStream, Status>>,
    ) -> Self {
        self.order_result_streams = Mutex::new(streams.into());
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

    /// Returns IDs of submitted orders.
    pub fn submitted_order_ids(&self) -> Arc<Mutex<Vec<Uuid>>> {
        self.submitted_order_ids.clone()
    }

    /// Returns order result stream requests.
    pub fn stream_order_results_requests(&self) -> Arc<Mutex<Vec<Timestamp>>> {
        self.stream_order_results_requests.clone()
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
        id: Uuid,
        order: &OrderValue,
        rationale: &str,
    ) -> Result<Order, ClientError> {
        self.submitted_order_ids.lock().await.push(id);
        self.submit_order_requests
            .lock()
            .await
            .push((order.clone(), rationale.into()));

        self.submitted_order
            .clone()
            .ok_or_else(|| not_configured("order submission"))
    }

    async fn order_result(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, ClientError> {
        if let Some(order) = self
            .pending_orders
            .iter()
            .find(|order| order.id() == order_id)
        {
            return Ok(Some((order.clone(), None)));
        }

        Ok(self
            .order_results
            .iter()
            .find(|(order, _)| order.id() == order_id)
            .map(|(order, result)| (order.clone(), Some(result.clone()))))
    }

    async fn order_results(
        &self,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, ClientError> {
        Ok(self
            .order_results
            .iter()
            .filter(|(order, _)| {
                let created_at = order.created_at();
                created_at >= from && created_at <= to
            })
            .cloned()
            .collect())
    }

    async fn stream_order_results(
        &self,
        since: Timestamp,
    ) -> Result<OrderResultStream, ClientError> {
        self.stream_order_results_requests.lock().await.push(since);

        if let Some(result) = self.order_result_streams.lock().await.pop_front() {
            return Ok(result?);
        }

        Ok(stream::iter(
            self.order_results(since, Timestamp::MAX)
                .await?
                .into_iter()
                .map(Ok),
        )
        .chain(stream::pending())
        .boxed())
    }

    async fn cancel_order(&self, order_id: Uuid) -> Result<(), ClientError> {
        self.cancel_order_requests.lock().await.push(order_id);

        if let Some(status) = &self.cancel_order_error {
            return Err(ClientError::Status(status.clone()));
        } else if self
            .pending_orders
            .iter()
            .any(|order| order.id() == order_id)
        {
            return Ok(());
        } else if self
            .order_results
            .iter()
            .any(|(order, _)| order.id() == order_id)
        {
            return Err(ClientError::Status(Status::failed_precondition(format!(
                "order {order_id} already completed"
            ))));
        }

        Err(ClientError::Status(Status::not_found(format!(
            "order {order_id} not found"
        ))))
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
    use piccat_core::{OrderSide, OrderType, TimeInForce};
    use rust_decimal::Decimal;
    use tonic::Code;

    mod stream_order_results {
        use super::*;

        fn order(created_at: Timestamp) -> Order {
            Order::new(
                Uuid::now_v7(),
                ContractId::new(1),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::ONE,
                TimeInForce::FillOrKill,
                created_at,
            )
        }

        #[tokio::test]
        async fn yield_results() {
            let time = sample_time();
            let fulfilled = order(time);
            let rejected = order(time + Duration::from_secs(1));
            let mut stream = StubBrokerClient::new()
                .with_order_results(vec![
                    (fulfilled.clone(), Ok(sample_fulfillment())),
                    (rejected.clone(), Err("rejected".into())),
                ])
                .stream_order_results(time)
                .await
                .unwrap();

            for (order, result) in [
                (fulfilled, Ok(sample_fulfillment())),
                (rejected, Err("rejected".into())),
            ] {
                assert_eq!(stream.next().await.unwrap().unwrap(), (order, result));
            }

            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn skip_results_of_orders_before_since() {
            let time = sample_time();
            let cancelled = order(time + Duration::from_secs(1));

            assert_eq!(
                StubBrokerClient::new()
                    .with_order_results(vec![
                        (order(time), Err("rejected".into())),
                        (cancelled.clone(), Err("cancelled".into())),
                    ])
                    .stream_order_results(time + Duration::from_secs(1))
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap(),
                (cancelled, Err("cancelled".into())),
            );
        }

        #[tokio::test]
        async fn stay_open_without_results() {
            assert!(
                poll!(
                    StubBrokerClient::new()
                        .stream_order_results(sample_time())
                        .await
                        .unwrap()
                        .next()
                )
                .is_pending()
            );
        }

        #[tokio::test]
        async fn use_streams_before_results() {
            let time = sample_time();
            let rejected = order(time);
            let cancelled = order(time);
            let client = StubBrokerClient::new()
                .with_order_results(vec![(rejected.clone(), Err("rejected".into()))])
                .with_order_result_streams(vec![
                    Err(Status::unavailable("disconnected")),
                    Ok(stream::iter([Ok((cancelled.clone(), Err("cancelled".into())))]).boxed()),
                ]);

            assert!(matches!(
                client.stream_order_results(time).await,
                Err(ClientError::Status(status)) if status.code() == Code::Unavailable
            ));

            for (order, result) in [
                (cancelled, Err("cancelled".into())),
                (rejected, Err("rejected".into())),
            ] {
                assert_eq!(
                    client
                        .stream_order_results(time)
                        .await
                        .unwrap()
                        .next()
                        .await
                        .unwrap()
                        .unwrap(),
                    (order, result),
                );
            }
        }

        #[tokio::test]
        async fn record_requests() {
            let times = [sample_time(), sample_time() + Duration::from_secs(1)];
            let client = StubBrokerClient::new();

            for time in times {
                assert!(client.stream_order_results(time).await.is_ok());
            }

            assert_eq!(*client.stream_order_results_requests().lock().await, times);
        }
    }
}
