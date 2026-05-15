//! A stub sub-AI client.

use super::{SubAiClient, SubAiClientError};
use alloc::sync::Arc;
use async_trait::async_trait;
use tokio::sync::Mutex;

/// A stub sub-AI client for tests.
pub struct StubSubAiClient {
    answers: Mutex<Vec<Result<String, SubAiClientError>>>,
    prompts: Arc<Mutex<Vec<String>>>,
}

impl StubSubAiClient {
    /// Creates a stub.
    pub fn new(answers: Vec<Result<String, SubAiClientError>>) -> Self {
        Self {
            answers: Mutex::new(answers.into_iter().rev().collect()),
            prompts: Default::default(),
        }
    }

    /// Returns prompts received by the stub.
    pub fn prompts(&self) -> Arc<Mutex<Vec<String>>> {
        self.prompts.clone()
    }
}

#[async_trait]
impl SubAiClient for StubSubAiClient {
    async fn run(&self, prompt: &str) -> Result<String, SubAiClientError> {
        self.prompts.lock().await.push(prompt.into());

        self.answers
            .lock()
            .await
            .pop()
            .unwrap_or(Err(SubAiClientError::new("no more stub answers")))
    }
}
