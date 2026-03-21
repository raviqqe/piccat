//! A stub AI client for testing.

use super::AiError;
use crate::{Decision, MarketData, Order, OrderSubmission, Portfolio, ai_client::AiClient};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubAiClient {
    decisions: Mutex<Vec<Result<Decision, AiError>>>,
}

impl StubAiClient {
    pub fn new(decisions: Vec<Result<Decision, AiError>>) -> Self {
        Self {
            decisions: Mutex::new(decisions.into_iter().rev().collect()),
        }
    }
}

#[async_trait]
impl AiClient for StubAiClient {
    async fn run(
        &self,
        _portfolio: &Portfolio,
        _market_data: &[MarketData],
        _concluded_submissions: &[(Order, OrderSubmission)],
    ) -> Result<Decision, AiError> {
        self.decisions
            .lock()
            .await
            .pop()
            .unwrap_or(Err(AiError::Other("no more stub decisions".into())))
    }
}
