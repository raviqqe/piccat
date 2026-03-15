//! The secret store of AWS Secrets Manager.

use super::SecretError;
use crate::secret_store::SecretStore;
use async_trait::async_trait;
use aws_sdk_secretsmanager::{
    Client, error::SdkError, operation::get_secret_value::GetSecretValueError,
};
use core::fmt::Debug;
use log::debug;

/// A secret store backed by AWS Secrets Manager.
#[derive(Debug)]
pub struct AwsSecretStore {
    client: Client,
}

impl AwsSecretStore {
    /// Creates a store using the default AWS configuration.
    pub async fn new() -> Self {
        Self {
            client: Client::new(
                &aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .load()
                    .await,
            ),
        }
    }
}

#[async_trait]
impl SecretStore for AwsSecretStore {
    async fn get(&self, name: &str) -> Result<String, SecretError> {
        debug!("fetching secret: {name}");

        self.client
            .get_secret_value()
            .secret_id(name)
            .send()
            .await?
            .secret_string()
            .ok_or_else(|| SecretError::NotFound(name.into()))
            .map(String::from)
    }
}

impl<R: Debug + Send + Sync + 'static> From<SdkError<GetSecretValueError, R>> for SecretError {
    fn from(error: SdkError<GetSecretValueError, R>) -> Self {
        match error.as_service_error() {
            Some(error) if error.is_resource_not_found_exception() => {
                Self::NotFound(error.to_string())
            }
            Some(_) | None => Self::Other(error.to_string()),
        }
    }
}
