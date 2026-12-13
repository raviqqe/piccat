//! A broker client.

mod error;

pub use self::error::ClientError;
use alloc::collections::BTreeSet;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core::time::Duration;
use pickat_core::{
    Bar, Contract, ContractId, Currency, MarketData, MarketDataHistory, MarketDepth, NewsArticle,
    Order, OrderAnalysis, OrderFulfillment, OrderValue, Portfolio, TickType,
};
use uuid::Uuid;

/// A broker client.
#[async_trait]
pub trait BrokerClient {
    /// Returns whether an account is a paper account.
    async fn paper(&self) -> Result<bool, ClientError>;

    /// Gets a contract.
    async fn get_contract(&self, contract_id: ContractId) -> Result<Contract, ClientError>;

    /// Lists contracts.
    async fn list_contracts(&self, ids: &[ContractId]) -> Result<Vec<Contract>, ClientError>;

    /// Searches contracts.
    async fn contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<Contract>, ClientError>;

    /// Returns whether market data is subscribed for a contract.
    async fn is_market_data_subscribed(&self, contract_id: ContractId)
    -> Result<bool, ClientError>;

    /// Lists contracts with market data subscriptions.
    async fn market_data_subscriptions(&self) -> Result<Vec<Contract>, ClientError>;

    /// Subscribes to market data for contracts.
    async fn subscribe_market_data(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<(), ClientError>;

    /// Unsubscribes from market data for a contract.
    async fn unsubscribe_market_data(&self, contract_id: ContractId) -> Result<(), ClientError>;

    /// Returns whether market depth is subscribed for a contract.
    async fn is_market_depth_subscribed(
        &self,
        contract_id: ContractId,
    ) -> Result<bool, ClientError>;

    /// Lists contracts with market depth subscriptions.
    async fn market_depth_subscriptions(&self) -> Result<Vec<Contract>, ClientError>;

    /// Subscribes to market depth for a contract.
    async fn subscribe_market_depth(&self, contract_id: ContractId) -> Result<(), ClientError>;

    /// Unsubscribes from market depth for a contract.
    async fn unsubscribe_market_depth(&self, contract_id: ContractId) -> Result<(), ClientError>;

    /// Lists recent news articles.
    async fn news_articles(&self, since: DateTime<Utc>) -> Result<Vec<NewsArticle>, ClientError>;

    /// Subscribes to contract news.
    async fn subscribe_contract_news(&self, contract_id: ContractId) -> Result<(), ClientError>;

    /// Unsubscribes from contract news.
    async fn unsubscribe_contract_news(&self, contract_id: ContractId) -> Result<(), ClientError>;

    /// Lists contract news articles.
    async fn contract_news_articles(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, ClientError>;

    /// Returns a portfolio.
    async fn portfolio(&self) -> Result<Portfolio, ClientError>;

    /// Returns market data.
    async fn market_data(&self, contract_id: ContractId) -> Result<MarketData, ClientError>;

    /// Returns market data history.
    async fn market_data_history(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
        price_tick_types: &[TickType],
        size_tick_types: &[TickType],
    ) -> Result<MarketDataHistory, ClientError>;

    /// Returns the latest bar.
    async fn latest_bar(
        &self,
        contract_id: ContractId,
        interval: Duration,
    ) -> Result<Option<Bar>, ClientError>;

    /// Lists bars.
    async fn bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: DateTime<Utc>,
    ) -> Result<Vec<Bar>, ClientError>;

    /// Returns a market depth.
    async fn market_depth(&self, contract_id: ContractId) -> Result<MarketDepth, ClientError>;

    /// Submits an order.
    async fn submit_order(&self, order: &OrderValue, rationale: &str)
    -> Result<Order, ClientError>;

    /// Returns an order and its result.
    async fn order_result(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, ClientError>;

    /// Returns order results.
    async fn order_results(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, ClientError>;

    /// Cancels an order.
    async fn cancel_order(&self, order_id: Uuid) -> Result<(), ClientError>;

    /// Analyzes an order.
    async fn analyze_order(&self, order: &OrderValue) -> Result<OrderAnalysis, ClientError>;
}
