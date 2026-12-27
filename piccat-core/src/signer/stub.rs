//! A stub signer.

use super::{Signer, SignerError};
use crate::PublicKey;
use alloc::collections::VecDeque;
use async_trait::async_trait;
use core::future::pending;
use tokio::sync::Mutex;

/// A stub signer that waits forever after returning all results.
pub struct StubSigner {
    public_key: PublicKey,
    results: Mutex<VecDeque<Result<Vec<u8>, SignerError>>>,
}

impl StubSigner {
    /// Creates a signer.
    pub fn new(
        public_key: PublicKey,
        results: impl IntoIterator<Item = Result<Vec<u8>, SignerError>>,
    ) -> Self {
        Self {
            public_key,
            results: Mutex::new(results.into_iter().collect()),
        }
    }
}

#[async_trait]
impl Signer for StubSigner {
    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }

    async fn sign(&self, _message: &[u8]) -> Result<Vec<u8>, SignerError> {
        if let Some(result) = self.results.lock().await.pop_front() {
            result
        } else {
            pending().await
        }
    }
}
