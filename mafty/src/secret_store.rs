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
    async fn get(&self, name: &str) -> Result<String, SecretError>;

    // TODO Implement `try_get`.
}
