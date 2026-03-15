//! A stub AI client for testing.

use super::AiError;
use crate::{MarketData, Portfolio, TradeDecision, ai_client::AiClient};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubAiClient {
    decisions: Mutex<Vec<Result<TradeDecision, AiError>>>,
}

impl StubAiClient {
    pub fn new(decisions: Vec<Result<TradeDecision, AiError>>) -> Self {
        Self {
            decisions: Mutex::new(decisions.into_iter().rev().collect()),
        }
    }
}

#[async_trait]
impl AiClient for StubAiClient {
    async fn analyze(
        &self,
        _portfolio: &Portfolio,
        _market_data: &[MarketData],
    ) -> Result<TradeDecision, AiError> {
        self.decisions
            .lock()
            .await
            .pop()
            .unwrap_or(Err(AiError::Other("no more stub decisions".into())))
    }
}
