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
    async fn try_get(&self, name: &str) -> Result<Option<String>, SecretError> {
        match env::var(name.to_uppercase()) {
            Ok(value) => Ok(Some(value)),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(error) => Err(SecretError::new(error)),
        }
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

    #[tokio::test]
    async fn return_none_for_missing_secret() {
        assert_eq!(
            EnvironmentSecretStore::new()
                .try_get("nonexistent_secret")
                .await
                .unwrap(),
            None,
        );
    }

    #[tokio::test]
    async fn return_value_for_existing_secret() {
        // SAFETY: The environment variable name is unique to this test.
        unsafe { env::set_var("ENVIRONMENT_SECRET_STORE_TEST_SECRET", "value") };

        let secret = EnvironmentSecretStore::new()
            .try_get("environment_secret_store_test_secret")
            .await;

        // SAFETY: The environment variable name is unique to this test.
        unsafe { env::remove_var("ENVIRONMENT_SECRET_STORE_TEST_SECRET") };

        assert_eq!(secret.unwrap(), Some("value".to_owned()));
    }
}
