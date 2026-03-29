//! An AI client.

mod error;
mod openai;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubAiClient;
pub use self::{error::AiClientError, openai::OpenaiClient};
use crate::{Contract, Decision, MarketData, Order, OrderSubmission, Portfolio};
use async_trait::async_trait;

/// A client for an AI model that produces trade decisions.
#[async_trait]
pub trait AiClient {
    /// Runs the AI model on the current portfolio and market data, returning a
    /// decision.
    async fn run(
        &self,
        contracts: &[Contract],
        portfolio: &Portfolio,
        market_data: &[MarketData],
        concluded_submissions: &[(Order, OrderSubmission)],
    ) -> Result<Decision, AiClientError>;
}
