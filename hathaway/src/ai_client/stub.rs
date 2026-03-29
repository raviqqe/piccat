//! A stub AI client for testing.

use super::AiClientError;
use crate::{
    Contract, Decision, MarketData, Order, OrderSubmission, Portfolio, ai_client::AiClient,
};
use async_trait::async_trait;
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct StubAiClient {
    decisions: Mutex<Vec<Result<Decision, AiClientError>>>,
}

impl StubAiClient {
    pub fn new(decisions: Vec<Result<Decision, AiClientError>>) -> Self {
        Self {
            decisions: Mutex::new(decisions.into_iter().rev().collect()),
        }
    }
}

#[async_trait]
impl AiClient for StubAiClient {
    async fn run(
        &self,
        _contracts: &[Contract],
        _portfolio: &Portfolio,
        _market_data: &[MarketData],
        _concluded_submissions: &[(Order, OrderSubmission)],
    ) -> Result<Decision, AiClientError> {
        self.decisions
            .lock()
            .await
            .pop()
            .unwrap_or(Err(AiClientError::new("no more stub decisions")))
    }
}
