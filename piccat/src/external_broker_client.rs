//! An external broker client.

mod contract_details;
mod error;
mod external_order;
mod interactive_brokers;
mod order_result_entry;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubExternalBrokerClient;
pub use self::{
    contract_details::ContractDetails, error::ExternalBrokerClientError,
    external_order::ExternalOrder, interactive_brokers::InteractiveBrokersExternalBrokerClient,
    order_result_entry::OrderResultEntry,
};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::pin::Pin;
use futures::Stream;
use piccat_core::{
    ContractValue, Currency, MarketDepthEvent, Money, NewsArticle, Order, OrderAnalysis,
    OrderValue, Position, TickSet, TradingDay,
};
use rust_decimal::Decimal;
use uuid::Uuid;

/// A stream of order results.
pub type OrderResultStream =
    Pin<Box<dyn Stream<Item = Result<OrderResultEntry, ExternalBrokerClientError>> + Send>>;

/// A stream of market depth events.
pub type MarketDepthStream =
    Pin<Box<dyn Stream<Item = Result<MarketDepthEvent, ExternalBrokerClientError>> + Send>>;

/// A stream of news articles.
pub type NewsArticleStream =
    Pin<Box<dyn Stream<Item = Result<NewsArticle, ExternalBrokerClientError>> + Send>>;

/// An external broker client.
#[async_trait]
pub trait ExternalBrokerClient {
    /// Returns `true` if an account is a paper account.
    fn is_paper(&self, account: Uuid) -> Result<bool, ExternalBrokerClientError>;

    /// Returns `true` if an account is configured.
    fn has_account(&self, account: Uuid) -> bool;

    /// Finds contracts.
    async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, ExternalBrokerClientError>;

    /// Returns contract details, or `None` if the contract is not available.
    async fn contract_details(
        &self,
        contract: &ContractValue,
    ) -> Result<Option<ContractDetails>, ExternalBrokerClientError>;

    /// Returns trading days.
    async fn trading_days(
        &self,
        contract: &ContractValue,
    ) -> Result<Vec<TradingDay>, ExternalBrokerClientError>;

    /// Returns cash balances.
    async fn cash(
        &self,
        account: Uuid,
    ) -> Result<BTreeMap<Currency, Decimal>, ExternalBrokerClientError>;

    /// Returns settled cash.
    async fn settled_cash(&self, account: Uuid)
    -> Result<Option<Money>, ExternalBrokerClientError>;

    /// Returns buying power.
    async fn buying_power(&self, account: Uuid)
    -> Result<Option<Money>, ExternalBrokerClientError>;

    /// Returns positions.
    async fn positions(
        &self,
        account: Uuid,
    ) -> Result<BTreeMap<ContractValue, Position>, ExternalBrokerClientError>;

    /// Subscribes to market data.
    async fn subscribe_market_data(
        &self,
        contract: &ContractValue,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<TickSet, ExternalBrokerClientError>> + Send>>,
        ExternalBrokerClientError,
    >;

    /// Subscribes to market depth updates.
    async fn subscribe_market_depth(
        &self,
        contract: &ContractValue,
        levels: usize,
    ) -> Result<MarketDepthStream, ExternalBrokerClientError>;

    /// Subscribes to news.
    async fn subscribe_news(&self) -> Result<Option<NewsArticleStream>, ExternalBrokerClientError>;

    /// Subscribes to news for a contract.
    async fn subscribe_contract_news(
        &self,
        contract: &ContractValue,
    ) -> Result<NewsArticleStream, ExternalBrokerClientError>;

    /// Submits an order.
    async fn submit_order(
        &self,
        account: Uuid,
        order: &Order,
        contract: &ContractValue,
    ) -> Result<ExternalOrder, ExternalBrokerClientError>;

    /// Returns order results.
    // TODO Refactor this.
    async fn order_results(&self) -> Result<OrderResultStream, ExternalBrokerClientError>;

    /// Cancels an order.
    async fn cancel_order(
        &self,
        account: Uuid,
        external_id: &str,
    ) -> Result<(), ExternalBrokerClientError>;

    /// Analyzes an order.
    async fn analyze_order(
        &self,
        account: Uuid,
        order: &OrderValue,
        contract: &ContractValue,
    ) -> Result<OrderAnalysis, ExternalBrokerClientError>;
}
