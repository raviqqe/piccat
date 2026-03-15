//! An AI client.

mod error;
mod openai;
#[cfg(test)]
mod stub;

#[cfg(test)]
pub use self::stub::StubAiClient;
pub use self::{error::AiError, openai::OpenAiClient};
use crate::{MarketData, Portfolio, TradeDecision};
use async_trait::async_trait;

/// A client for an AI model that produces trade decisions.
#[async_trait]
pub trait AiClient {
    /// Analyzes the current portfolio and market data, returning a trade
    /// decision.
    async fn analyze(
        &self,
        portfolio: &Portfolio,
        market_data: &[MarketData],
    ) -> Result<TradeDecision, AiError>;
}
