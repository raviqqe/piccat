//! A secret store.

#[cfg(feature = "aws")]
mod aws;
mod environment;
mod error;

#[cfg(feature = "aws")]
pub use self::aws::AwsSecretStore;
pub use self::{environment::EnvironmentSecretStore, error::SecretError};
use async_trait::async_trait;

/// A secret store.
#[async_trait]
pub trait SecretStore {
    /// Retrieves a secret.
    async fn get(&self, name: &str) -> Result<String, SecretError> {
        self.try_get(name)
            .await?
            .ok_or_else(|| SecretError::new(format!("secret not found: {name}")))
    }

    /// Tries to retrieve a secret.
    async fn try_get(&self, name: &str) -> Result<Option<String>, SecretError>;
}
