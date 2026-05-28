//! A stub broker client.

use crate::{Broker, ClientError};
use alloc::collections::{BTreeMap, BTreeSet};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{
    Contract, ContractId, Currency, MarketData, MarketDataHistory, MarketDepth, NewsArticle, Order,
    OrderAnalysis, OrderFulfillment, OrderValue, Portfolio, TickType,
};
use tonic::Status;
use uuid::Uuid;

/// A stub broker client.
#[derive(Default)]
pub struct StubBrokerClient {
    paper: bool,
    contracts: Vec<Contract>,
    portfolio: Option<Portfolio>,
    analysis: Option<OrderAnalysis>,
    order_results: Vec<(Order, Result<OrderFulfillment, String>)>,
    news_articles: Vec<NewsArticle>,
    market_data: BTreeMap<ContractId, MarketData>,
    market_data_history: BTreeMap<ContractId, MarketDataHistory>,
    market_depth: BTreeMap<ContractId, MarketDepth>,
    submitted_order: Option<Order>,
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

    /// Sets concluded order results.
    pub fn with_order_results(
        mut self,
        order_results: Vec<(Order, Result<OrderFulfillment, String>)>,
    ) -> Self {
        self.order_results = order_results;
        self
    }

    /// Sets news articles.
    pub fn with_news_articles(mut self, news_articles: Vec<NewsArticle>) -> Self {
        self.news_articles = news_articles;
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
}

fn not_configured(name: &str) -> ClientError {
    ClientError::Status(Status::not_found(format!("stub: {name} not configured")))
}

#[async_trait]
impl Broker for StubBrokerClient {
    async fn paper(&self) -> Result<bool, ClientError> {
        Ok(self.paper)
    }

    async fn get_contract(&self, contract_id: ContractId) -> Result<Contract, ClientError> {
        self.contracts
            .iter()
            .find(|contract| contract.id() == contract_id)
            .cloned()
            .ok_or_else(|| not_configured("contract"))
    }

    async fn list_contracts(&self, ids: &[ContractId]) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .contracts
            .iter()
            .filter(|contract| ids.contains(&contract.id()))
            .cloned()
            .collect())
    }

    async fn is_market_data_subscribed(
        &self,
        _contract_id: ContractId,
    ) -> Result<bool, ClientError> {
        Ok(false)
    }

    async fn subscribed_contracts(&self) -> Result<Vec<Contract>, ClientError> {
        Ok(self.contracts.clone())
    }

    async fn subscribe_market_data(
        &self,
        _contract_ids: &BTreeSet<ContractId>,
    ) -> Result<(), ClientError> {
        Ok(())
    }

    async fn subscribe_market_depth(&self, _contract_id: ContractId) -> Result<(), ClientError> {
        Ok(())
    }

    async fn unsubscribe_market_depth(&self, _contract_id: ContractId) -> Result<(), ClientError> {
        Ok(())
    }

    async fn news_articles(&self, _since: DateTime<Utc>) -> Result<Vec<NewsArticle>, ClientError> {
        Ok(self.news_articles.clone())
    }

    async fn subscribe_contract_news(&self, _contract_id: ContractId) -> Result<(), ClientError> {
        Ok(())
    }

    async fn contract_news_articles(
        &self,
        _contract_id: ContractId,
        _since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, ClientError> {
        Ok(self.news_articles.clone())
    }

    async fn contracts(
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

    async fn portfolio(&self) -> Result<Portfolio, ClientError> {
        self.portfolio
            .clone()
            .ok_or_else(|| not_configured("portfolio"))
    }

    async fn market_data(&self, contract_id: ContractId) -> Result<MarketData, ClientError> {
        Ok(self
            .market_data
            .get(&contract_id)
            .cloned()
            .unwrap_or_else(|| MarketData::new(contract_id, Utc::now())))
    }

    async fn market_data_history(
        &self,
        contract_id: ContractId,
        _since: DateTime<Utc>,
        _price_tick_types: &[TickType],
        _size_tick_types: &[TickType],
    ) -> Result<MarketDataHistory, ClientError> {
        self.market_data_history
            .get(&contract_id)
            .cloned()
            .ok_or_else(|| not_configured("market data history"))
    }

    async fn market_depth(&self, contract_id: ContractId) -> Result<MarketDepth, ClientError> {
        self.market_depth
            .get(&contract_id)
            .cloned()
            .ok_or_else(|| not_configured("market depth"))
    }

    async fn submit_order(
        &self,
        _order: &OrderValue,
        _rationale: &str,
    ) -> Result<Order, ClientError> {
        self.submitted_order
            .clone()
            .ok_or_else(|| not_configured("order submission"))
    }

    async fn order_result(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, ClientError> {
        Ok(self
            .order_results
            .iter()
            .find(|(order, _)| order.id() == order_id)
            .map(|(order, result)| (order.clone(), Some(result.clone()))))
    }

    async fn order_results(
        &self,
        _from: DateTime<Utc>,
        _to: DateTime<Utc>,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, ClientError> {
        Ok(self.order_results.clone())
    }

    async fn cancel_order(&self, _order_id: Uuid) -> Result<(), ClientError> {
        Ok(())
    }

    async fn analyze_order(&self, _order: &OrderValue) -> Result<OrderAnalysis, ClientError> {
        self.analysis
            .clone()
            .ok_or_else(|| not_configured("order analysis"))
    }
}
