//! An environment variable-backed secret store.

use super::SecretError;
use crate::secret_store::SecretStore;
use async_trait::async_trait;
use std::env;

/// A secret store that reads from environment variables.
///
/// Suitable for local development and testing.
#[derive(Debug, Default)]
pub struct EnvironmentSecretStore;

impl EnvironmentSecretStore {
    /// Creates a store.
    pub const fn new() -> Self {
        Self
    }
}

#[async_trait]
impl SecretStore for EnvironmentSecretStore {
    async fn get(&self, name: &str) -> Result<String, SecretError> {
        let name = name.to_uppercase();

        Ok(env::var(&name).map_err(|_| SecretError::new(format!("secret not found: {name}")))?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn return_missing_error() {
        assert!(
            EnvironmentSecretStore::new()
                .get("nonexistent_secret")
                .await
                .is_err()
        );
    }
}
