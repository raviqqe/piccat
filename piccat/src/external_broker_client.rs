//! An external broker client.

mod contract_rule;
mod error;
mod external_order;
mod interactive_brokers;
mod order_event_entry;
mod order_outcome_entry;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubExternalBrokerClient;
pub use self::{
    contract_rule::ContractRule, error::ExternalBrokerClientError, external_order::ExternalOrder,
    interactive_brokers::InteractiveBrokersExternalBrokerClient,
    order_event_entry::OrderEventEntry, order_outcome_entry::OrderOutcomeEntry,
};
use crate::AccountId;
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use core::pin::Pin;
use futures::Stream;
use piccat_core::{
    BrokerKind, ContractValue, Currency, MarketDepthEvent, Money, NewsArticle, Order,
    OrderAnalysis, OrderValue, Position, TickSet, TradingDay,
};
use rust_decimal::Decimal;

/// A stream of order events.
pub type OrderEventStream =
    Pin<Box<dyn Stream<Item = Result<OrderEventEntry, ExternalBrokerClientError>> + Send>>;

/// A stream of order outcomes.
pub type OrderOutcomeStream =
    Pin<Box<dyn Stream<Item = Result<OrderOutcomeEntry, ExternalBrokerClientError>> + Send>>;

/// A stream of market depth events.
pub type MarketDepthStream =
    Pin<Box<dyn Stream<Item = Result<MarketDepthEvent, ExternalBrokerClientError>> + Send>>;

/// A stream of news articles.
pub type NewsArticleStream =
    Pin<Box<dyn Stream<Item = Result<NewsArticle, ExternalBrokerClientError>> + Send>>;

/// An external broker client.
#[async_trait]
pub trait ExternalBrokerClient {
    /// Returns a configured account.
    fn account(&self, broker: BrokerKind, external_account: &str) -> Option<AccountId>;

    /// Returns `true` if an account is a paper account.
    fn is_paper(&self, account: AccountId) -> Result<bool, ExternalBrokerClientError>;

    /// Returns `true` if an account is configured.
    fn has_account(&self, account: AccountId) -> bool;

    /// Finds contracts.
    async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, ExternalBrokerClientError>;

    /// Returns a contract rule.
    async fn contract_rule(
        &self,
        contract: &ContractValue,
    ) -> Result<ContractRule, ExternalBrokerClientError>;

    /// Returns trading days.
    async fn trading_days(
        &self,
        contract: &ContractValue,
    ) -> Result<Vec<TradingDay>, ExternalBrokerClientError>;

    /// Returns cash balances.
    async fn cash(
        &self,
        account: AccountId,
    ) -> Result<BTreeMap<Currency, Decimal>, ExternalBrokerClientError>;

    /// Returns settled cash.
    async fn settled_cash(
        &self,
        account: AccountId,
    ) -> Result<Option<Money>, ExternalBrokerClientError>;

    /// Returns buying power.
    async fn buying_power(&self, account: AccountId) -> Result<Money, ExternalBrokerClientError>;

    /// Returns positions.
    async fn positions(
        &self,
        account: AccountId,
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
        account: AccountId,
        order: &Order,
        contract: &ContractValue,
    ) -> Result<ExternalOrder, ExternalBrokerClientError>;

    /// Returns order events.
    async fn order_events(&self) -> Result<OrderEventStream, ExternalBrokerClientError>;

    /// Returns order outcomes.
    // TODO Refactor this.
    async fn order_outcomes(&self) -> Result<OrderOutcomeStream, ExternalBrokerClientError>;

    /// Cancels an order.
    async fn cancel_order(
        &self,
        account: AccountId,
        external_id: &str,
    ) -> Result<(), ExternalBrokerClientError>;

    /// Analyzes an order.
    async fn analyze_order(
        &self,
        account: AccountId,
        order: &OrderValue,
        contract: &ContractValue,
    ) -> Result<OrderAnalysis, ExternalBrokerClientError>;
}
