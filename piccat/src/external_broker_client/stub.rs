//! A stub broker client.

use super::{ContractRule, ExternalBrokerClient, ExternalBrokerClientError, ExternalOrder};
use crate::{
    external_broker_client::{
        MarketDepthStream, NewsArticleStream, OrderResultEntry, OrderResultStream,
    },
    test::{LIVE_ACCOUNT, sample_contract_rule},
};
use alloc::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};
use async_trait::async_trait;
use core::{
    mem::take,
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering},
};
use futures::{Stream, StreamExt, channel::mpsc::UnboundedReceiver, stream};
use jiff::Timestamp;
use piccat_core::{
    AccountId, BrokerKind, ContractValue, Currency, MarketDepthEvent, MarketDepthUpdate, Money,
    NewsArticle, Order, OrderAnalysis, OrderValue, Position, TickSet, TradingDay,
};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::{Mutex, Semaphore};

#[derive(Debug)]
pub struct StubExternalBrokerClient {
    accounts: BTreeSet<AccountId>,
    paper_accounts: BTreeSet<AccountId>,
    contract_rules: BTreeMap<String, Result<ContractRule, ExternalBrokerClientError>>,
    trading_days: Vec<TradingDay>,
    cash: BTreeMap<Currency, Decimal>,
    settled_cash: Option<Money>,
    buying_power: Money,
    positions: BTreeMap<ContractValue, Position>,
    ticks: Mutex<Vec<Result<TickSet, ExternalBrokerClientError>>>,
    tick_streams: Mutex<VecDeque<UnboundedReceiver<Result<TickSet, ExternalBrokerClientError>>>>,
    depth_events: Mutex<Vec<Result<MarketDepthEvent, ExternalBrokerClientError>>>,
    news_articles: Mutex<Vec<Result<NewsArticle, ExternalBrokerClientError>>>,
    contract_news_articles: Mutex<Vec<Result<NewsArticle, ExternalBrokerClientError>>>,
    submitted_orders: Mutex<Vec<(AccountId, Order)>>,
    cancelled_orders: Mutex<Vec<(AccountId, String)>>,
    analyzed_orders: Mutex<Vec<OrderValue>>,
    contract_news_subscribers: Mutex<Vec<String>>,
    submissions: Mutex<VecDeque<Result<(), ExternalBrokerClientError>>>,
    analyses: Mutex<VecDeque<Result<OrderAnalysis, ExternalBrokerClientError>>>,
    cancellations: Mutex<VecDeque<Result<(), ExternalBrokerClientError>>>,
    order_results: Mutex<VecDeque<Result<OrderResultEntry, ExternalBrokerClientError>>>,
    market_data_subscriptions: Mutex<VecDeque<Result<(), ExternalBrokerClientError>>>,
    depth_subscriptions: Mutex<VecDeque<Result<(), ExternalBrokerClientError>>>,
    news_subscriptions: Mutex<VecDeque<Result<(), ExternalBrokerClientError>>>,
    contract_news_subscriptions: Mutex<VecDeque<Result<(), ExternalBrokerClientError>>>,
    submission_gate: Option<Arc<Semaphore>>,
    close_streams_after_items: bool,
    skip_news_subscription: bool,
    contract_rule_query_count: AtomicUsize,
    subscription_count: AtomicUsize,
    depth_subscription_count: AtomicUsize,
    news_subscription_count: AtomicUsize,
    contract_news_subscription_count: AtomicUsize,
}

impl StubExternalBrokerClient {
    pub fn new(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
        ticks: Vec<TickSet>,
    ) -> Self {
        Self {
            accounts: [LIVE_ACCOUNT].into(),
            paper_accounts: BTreeSet::new(),
            contract_rules: Default::default(),
            trading_days: vec![],
            cash,
            settled_cash: None,
            buying_power: Money::new(Decimal::ZERO, Currency::Usd),
            positions,
            ticks: Mutex::new(ticks.into_iter().map(Ok).collect()),
            tick_streams: Default::default(),
            depth_events: Default::default(),
            news_articles: Default::default(),
            contract_news_articles: Default::default(),
            submitted_orders: Default::default(),
            cancelled_orders: Default::default(),
            analyzed_orders: Default::default(),
            contract_news_subscribers: Default::default(),
            submissions: Default::default(),
            analyses: Default::default(),
            cancellations: Default::default(),
            order_results: Default::default(),
            market_data_subscriptions: Default::default(),
            depth_subscriptions: Default::default(),
            news_subscriptions: Default::default(),
            contract_news_subscriptions: Default::default(),
            submission_gate: None,
            close_streams_after_items: false,
            skip_news_subscription: false,
            contract_rule_query_count: Default::default(),
            subscription_count: Default::default(),
            depth_subscription_count: Default::default(),
            news_subscription_count: Default::default(),
            contract_news_subscription_count: Default::default(),
        }
    }

    /// Adds a configured account.
    pub fn with_account(mut self, account: AccountId) -> Self {
        self.accounts.insert(account);
        self
    }

    /// Adds a configured paper account.
    pub fn with_paper_account(mut self, account: AccountId) -> Self {
        self.accounts.insert(account);
        self.paper_accounts.insert(account);
        self
    }

    /// Sets a result of a contract rule for a symbol.
    pub fn with_contract_rule(
        mut self,
        symbol: &str,
        result: Result<ContractRule, ExternalBrokerClientError>,
    ) -> Self {
        self.contract_rules.insert(symbol.into(), result);
        self
    }

    pub fn contract_rule_query_count(&self) -> usize {
        self.contract_rule_query_count.load(Ordering::Relaxed)
    }

    /// Sets trading days.
    pub fn with_trading_days(mut self, days: Vec<TradingDay>) -> Self {
        self.trading_days = days;
        self
    }

    /// Sets settled cash.
    pub fn with_settled_cash(mut self, value: Money) -> Self {
        self.settled_cash = Some(value);
        self
    }

    /// Sets buying power.
    pub fn with_buying_power(mut self, value: Money) -> Self {
        self.buying_power = value;
        self
    }

    /// Closes subscription streams after their queued items are drained,
    /// rather than keeping them open indefinitely.
    pub fn close_streams_after_items(mut self) -> Self {
        self.close_streams_after_items = true;
        self
    }

    /// Suppresses news subscription, as if no news provider were configured.
    pub fn skip_news_subscription(mut self) -> Self {
        self.skip_news_subscription = true;
        self
    }

    /// Queues depth row updates to be drained by the next subscription.
    pub fn enqueue_depth_updates(mut self, updates: Vec<MarketDepthUpdate>) -> Self {
        self.depth_events
            .get_mut()
            .extend(updates.into_iter().map(MarketDepthEvent::Update).map(Ok));
        self
    }

    /// Queues a depth reset to be drained by the next subscription.
    pub fn enqueue_depth_reset(mut self, time: Timestamp) -> Self {
        self.depth_events
            .get_mut()
            .push(Ok(MarketDepthEvent::Reset(time)));
        self
    }

    /// Queues an error to surface from the next depth subscription stream.
    pub fn enqueue_depth_stream_error(mut self, error: ExternalBrokerClientError) -> Self {
        self.depth_events.get_mut().push(Err(error));
        self
    }

    /// Queues tick sets to be drained by the next market data subscription.
    pub async fn enqueue_ticks(&self, ticks: Vec<TickSet>) {
        self.ticks.lock().await.extend(ticks.into_iter().map(Ok));
    }

    /// Queues an error to surface from the next market data subscription
    /// stream.
    pub fn enqueue_tick_stream_error(mut self, error: ExternalBrokerClientError) -> Self {
        self.ticks.get_mut().push(Err(error));
        self
    }

    /// Queues a stream to return from the next market data subscription.
    pub fn enqueue_tick_stream(
        mut self,
        stream: UnboundedReceiver<Result<TickSet, ExternalBrokerClientError>>,
    ) -> Self {
        self.tick_streams.get_mut().push_back(stream);
        self
    }

    /// Queues a result to surface from the next market data subscription
    /// request.
    pub fn enqueue_market_data_subscription(
        mut self,
        result: Result<(), ExternalBrokerClientError>,
    ) -> Self {
        self.market_data_subscriptions.get_mut().push_back(result);
        self
    }

    /// Queues a result to surface from the next depth subscription request.
    pub fn enqueue_depth_subscription(
        mut self,
        result: Result<(), ExternalBrokerClientError>,
    ) -> Self {
        self.depth_subscriptions.get_mut().push_back(result);
        self
    }

    pub fn depth_subscription_count(&self) -> usize {
        self.depth_subscription_count.load(Ordering::Relaxed)
    }

    /// Queues news articles to be drained by the next news subscription.
    pub fn enqueue_news_articles(mut self, articles: Vec<NewsArticle>) -> Self {
        self.news_articles
            .get_mut()
            .extend(articles.into_iter().map(Ok));
        self
    }

    /// Queues an error to surface from the next news subscription stream.
    pub fn enqueue_news_stream_error(mut self, error: ExternalBrokerClientError) -> Self {
        self.news_articles.get_mut().push(Err(error));
        self
    }

    /// Queues a result to surface from the next news subscription request.
    pub fn enqueue_news_subscription(
        mut self,
        result: Result<(), ExternalBrokerClientError>,
    ) -> Self {
        self.news_subscriptions.get_mut().push_back(result);
        self
    }

    pub fn news_subscription_count(&self) -> usize {
        self.news_subscription_count.load(Ordering::Relaxed)
    }

    /// Queues news articles to be drained by the next contract news
    /// subscription.
    pub fn enqueue_contract_news_articles(mut self, articles: Vec<NewsArticle>) -> Self {
        self.contract_news_articles
            .get_mut()
            .extend(articles.into_iter().map(Ok));
        self
    }

    /// Queues an error to surface from the next contract news subscription
    /// stream.
    pub fn enqueue_contract_news_stream_error(mut self, error: ExternalBrokerClientError) -> Self {
        self.contract_news_articles.get_mut().push(Err(error));
        self
    }

    /// Queues a result to surface from the next contract news subscription
    /// request.
    pub fn enqueue_contract_news_subscription(
        mut self,
        result: Result<(), ExternalBrokerClientError>,
    ) -> Self {
        self.contract_news_subscriptions.get_mut().push_back(result);
        self
    }

    pub fn contract_news_subscription_count(&self) -> usize {
        self.contract_news_subscription_count
            .load(Ordering::Relaxed)
    }

    pub async fn contract_news_subscribers(&self) -> Vec<String> {
        self.contract_news_subscribers.lock().await.clone()
    }

    /// Queues a result to surface from the next order submission.
    pub fn enqueue_submission(mut self, result: Result<(), ExternalBrokerClientError>) -> Self {
        self.submissions.get_mut().push_back(result);
        self
    }

    /// Makes order submissions take a permit before they send an order and another one after that.
    pub fn with_submission_gate(mut self, gate: Arc<Semaphore>) -> Self {
        self.submission_gate = Some(gate);
        self
    }

    async fn pass_submission_gate(&self) {
        if let Some(gate) = &self.submission_gate {
            gate.acquire().await.unwrap().forget();
        }
    }

    /// Queues an analysis to resolve the next order analysis with.
    pub fn enqueue_analysis(
        mut self,
        analysis: Result<OrderAnalysis, ExternalBrokerClientError>,
    ) -> Self {
        self.analyses.get_mut().push_back(analysis);
        self
    }

    /// Queues a cancellation result for the next cancel request.
    pub fn enqueue_cancellation(mut self, result: Result<(), ExternalBrokerClientError>) -> Self {
        self.cancellations.get_mut().push_back(result);
        self
    }

    /// Queues a result to surface from the next call to
    /// [`ExternalBrokerClient::order_results`].
    pub fn enqueue_order_result(
        mut self,
        result: Result<OrderResultEntry, ExternalBrokerClientError>,
    ) -> Self {
        self.order_results.get_mut().push_back(result);
        self
    }

    pub async fn submitted_orders(&self) -> Vec<Order> {
        self.submitted_orders
            .lock()
            .await
            .iter()
            .map(|(_, order)| order.clone())
            .collect()
    }

    pub async fn submitted_orders_for(&self, account: AccountId) -> Vec<Order> {
        self.submitted_orders
            .lock()
            .await
            .iter()
            .filter(|(order_account, _)| *order_account == account)
            .map(|(_, order)| order.clone())
            .collect()
    }

    pub async fn cancelled_orders(&self) -> Vec<String> {
        self.cancelled_orders
            .lock()
            .await
            .iter()
            .map(|(_, id)| id.clone())
            .collect()
    }

    pub async fn cancelled_orders_for(&self, account: AccountId) -> Vec<String> {
        self.cancelled_orders
            .lock()
            .await
            .iter()
            .filter(|(order_account, _)| *order_account == account)
            .map(|(_, id)| id.clone())
            .collect()
    }

    pub async fn analyzed_orders(&self) -> Vec<OrderValue> {
        self.analyzed_orders.lock().await.clone()
    }

    pub fn subscription_count(&self) -> usize {
        self.subscription_count.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl ExternalBrokerClient for StubExternalBrokerClient {
    // External accounts are the same as account IDs.
    fn account(&self, broker: BrokerKind, external_account: &str) -> Option<AccountId> {
        if broker != BrokerKind::Stub {
            return None;
        }

        external_account
            .parse()
            .ok()
            .filter(|account| self.accounts.contains(account))
    }

    fn is_paper(&self, account: AccountId) -> Result<bool, ExternalBrokerClientError> {
        if self.accounts.contains(&account) {
            Ok(self.paper_accounts.contains(&account))
        } else {
            Err(ExternalBrokerClientError::new(format!(
                "account {account} not configured"
            )))
        }
    }

    fn has_account(&self, account: AccountId) -> bool {
        self.accounts.contains(&account)
    }

    async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, ExternalBrokerClientError> {
        Ok(vec![ContractValue::new(
            symbol.into(),
            currency,
            exchange.unwrap_or("SMART").into(),
        )])
    }

    async fn contract_rule(
        &self,
        contract: &ContractValue,
    ) -> Result<ContractRule, ExternalBrokerClientError> {
        self.contract_rule_query_count
            .fetch_add(1, Ordering::Relaxed);

        self.contract_rules
            .get(contract.symbol())
            .cloned()
            .unwrap_or_else(|| Ok(sample_contract_rule()))
    }

    async fn trading_days(
        &self,
        _contract: &ContractValue,
    ) -> Result<Vec<TradingDay>, ExternalBrokerClientError> {
        Ok(self.trading_days.clone())
    }

    async fn cash(
        &self,
        _account: AccountId,
    ) -> Result<BTreeMap<Currency, Decimal>, ExternalBrokerClientError> {
        Ok(self.cash.clone())
    }

    async fn settled_cash(
        &self,
        _account: AccountId,
    ) -> Result<Option<Money>, ExternalBrokerClientError> {
        Ok(self.settled_cash)
    }

    async fn buying_power(&self, _account: AccountId) -> Result<Money, ExternalBrokerClientError> {
        Ok(self.buying_power)
    }

    async fn positions(
        &self,
        _account: AccountId,
    ) -> Result<BTreeMap<ContractValue, Position>, ExternalBrokerClientError> {
        Ok(self.positions.clone())
    }

    async fn subscribe_market_data(
        &self,
        _contract: &ContractValue,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<TickSet, ExternalBrokerClientError>> + Send>>,
        ExternalBrokerClientError,
    > {
        self.subscription_count.fetch_add(1, Ordering::Relaxed);

        self.market_data_subscriptions
            .lock()
            .await
            .pop_front()
            .unwrap_or(Ok(()))?;

        if let Some(stream) = self.tick_streams.lock().await.pop_front() {
            return Ok(Box::pin(stream));
        }

        let items = stream::iter(take(&mut *self.ticks.lock().await));

        Ok(if self.close_streams_after_items {
            Box::pin(items)
        } else {
            Box::pin(items.chain(stream::pending()))
        })
    }

    async fn subscribe_market_depth(
        &self,
        _contract: &ContractValue,
        _levels: usize,
    ) -> Result<MarketDepthStream, ExternalBrokerClientError> {
        self.depth_subscription_count
            .fetch_add(1, Ordering::Relaxed);

        self.depth_subscriptions
            .lock()
            .await
            .pop_front()
            .unwrap_or(Ok(()))?;

        let items = stream::iter(take(&mut *self.depth_events.lock().await));

        Ok(if self.close_streams_after_items {
            Box::pin(items)
        } else {
            Box::pin(items.chain(stream::pending()))
        })
    }

    async fn subscribe_news(&self) -> Result<Option<NewsArticleStream>, ExternalBrokerClientError> {
        if self.skip_news_subscription {
            return Ok(None);
        }

        self.news_subscription_count.fetch_add(1, Ordering::Relaxed);

        self.news_subscriptions
            .lock()
            .await
            .pop_front()
            .unwrap_or(Ok(()))?;

        let items = stream::iter(take(&mut *self.news_articles.lock().await));

        Ok(Some(if self.close_streams_after_items {
            Box::pin(items)
        } else {
            Box::pin(items.chain(stream::pending()))
        }))
    }

    async fn subscribe_contract_news(
        &self,
        contract: &ContractValue,
    ) -> Result<NewsArticleStream, ExternalBrokerClientError> {
        self.contract_news_subscription_count
            .fetch_add(1, Ordering::Relaxed);
        self.contract_news_subscribers
            .lock()
            .await
            .push(contract.symbol().into());

        self.contract_news_subscriptions
            .lock()
            .await
            .pop_front()
            .unwrap_or(Ok(()))?;

        let items = stream::iter(take(&mut *self.contract_news_articles.lock().await));

        Ok(if self.close_streams_after_items {
            Box::pin(items)
        } else {
            Box::pin(items.chain(stream::pending()))
        })
    }

    async fn order_results(&self) -> Result<OrderResultStream, ExternalBrokerClientError> {
        let items = stream::iter(take(&mut *self.order_results.lock().await));

        Ok(if self.close_streams_after_items {
            Box::pin(items)
        } else {
            Box::pin(items.chain(stream::pending()))
        })
    }

    async fn submit_order(
        &self,
        account: AccountId,
        order: &Order,
        _contract: &ContractValue,
    ) -> Result<ExternalOrder, ExternalBrokerClientError> {
        self.pass_submission_gate().await;

        let external_id = {
            let mut orders = self.submitted_orders.lock().await;
            orders.push((account, order.clone()));
            format!("stub-{}", orders.len())
        };

        self.pass_submission_gate().await;

        self.submissions
            .lock()
            .await
            .pop_front()
            .unwrap_or(Ok(()))?;

        Ok(ExternalOrder::new(
            external_id,
            BrokerKind::Stub,
            Value::Null,
        ))
    }

    async fn cancel_order(
        &self,
        account: AccountId,
        external_id: &str,
    ) -> Result<(), ExternalBrokerClientError> {
        self.cancelled_orders
            .lock()
            .await
            .push((account, external_id.into()));

        self.cancellations
            .lock()
            .await
            .pop_front()
            .unwrap_or(Ok(()))
    }

    async fn analyze_order(
        &self,
        _account: AccountId,
        order: &OrderValue,
        contract: &ContractValue,
    ) -> Result<OrderAnalysis, ExternalBrokerClientError> {
        self.analyzed_orders.lock().await.push(order.clone());

        self.analyses
            .lock()
            .await
            .pop_front()
            .unwrap_or_else(|| Ok(OrderAnalysis::new(Decimal::ZERO, contract.currency())))
    }
}
