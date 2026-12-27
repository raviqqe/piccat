//! A broker client.

mod error;
#[cfg(any(test, feature = "test"))]
mod stub;

pub use self::error::ClientError;
#[cfg(any(test, feature = "test"))]
pub use self::stub::StubBrokerClient;
use alloc::collections::BTreeSet;
use async_trait::async_trait;
use core::time::Duration;
use futures::stream::BoxStream;
use jiff::Timestamp;
use piccat_core::{
    Bar, Contract, ContractId, Currency, MarketData, MarketDataHistory, MarketDepth, NewsArticle,
    Order, OrderAnalysis, OrderFulfillment, OrderValue, Portfolio, TickType, TradingDay,
};
use uuid::Uuid;

/// A broker client.
#[async_trait]
pub trait BrokerClient {
    /// Returns whether an account is a paper account.
    async fn paper(&self) -> Result<bool, ClientError>;

    /// Returns a contract.
    async fn contract(&self, contract_id: ContractId) -> Result<Contract, ClientError>;

    /// Lists contracts.
    async fn contracts(&self, ids: &[ContractId]) -> Result<Vec<Contract>, ClientError>;

    /// Finds contracts.
    async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<Contract>, ClientError>;

    /// Lists trading days.
    async fn trading_days(&self, contract_id: ContractId) -> Result<Vec<TradingDay>, ClientError>;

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
    async fn news_articles(&self, since: Timestamp) -> Result<Vec<NewsArticle>, ClientError>;

    /// Subscribes to contract news.
    async fn subscribe_contract_news(&self, contract_id: ContractId) -> Result<(), ClientError>;

    /// Unsubscribes from contract news.
    async fn unsubscribe_contract_news(&self, contract_id: ContractId) -> Result<(), ClientError>;

    /// Lists contract news articles.
    async fn contract_news_articles(
        &self,
        contract_id: ContractId,
        since: Timestamp,
    ) -> Result<Vec<NewsArticle>, ClientError>;

    /// Returns a portfolio.
    async fn portfolio(&self) -> Result<Portfolio, ClientError>;

    /// Returns market data.
    async fn market_data(&self, contract_id: ContractId) -> Result<MarketData, ClientError>;

    /// Returns market data history.
    async fn market_data_history(
        &self,
        contract_id: ContractId,
        since: Timestamp,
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
        since: Timestamp,
    ) -> Result<Vec<Bar>, ClientError>;

    /// Streams bars.
    async fn stream_bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
    ) -> Result<BoxStream<'static, Result<Bar, ClientError>>, ClientError>;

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
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, ClientError>;

    /// Streams order results.
    ///
    /// Results stored since the given time come first. Then, the stream yields
    /// the current result of an order every time a result is stored for it. So
    /// the same order can arrive more than once, and the last result received
    /// for an order is its current one.
    async fn stream_order_results(
        &self,
        since: Timestamp,
    ) -> Result<
        BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), ClientError>>,
        ClientError,
    >;

    /// Cancels an order.
    async fn cancel_order(&self, order_id: Uuid) -> Result<(), ClientError>;

    /// Analyzes an order.
    async fn analyze_order(&self, order: &OrderValue) -> Result<OrderAnalysis, ClientError>;
}
