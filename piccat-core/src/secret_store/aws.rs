//! The secret store of AWS Secrets Manager.

use super::SecretError;
use crate::secret_store::SecretStore;
use async_trait::async_trait;
use aws_sdk_secretsmanager::{
    Client, error::SdkError, operation::get_secret_value::GetSecretValueError,
};
use aws_smithy_http_client::{
    Builder,
    tls::{self, rustls_provider::CryptoMode},
};
use core::fmt::Debug;
use std::env;
use tracing::debug;

/// A secret store by AWS Secrets Manager.
#[derive(Debug)]
pub struct AwsSecretStore {
    client: Client,
}

impl AwsSecretStore {
    /// Creates a store.
    pub async fn try_new() -> Result<Self, SecretError> {
        Ok(Self {
            client: Client::new(
                &aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .http_client(
                        Builder::new()
                            .tls_provider(tls::Provider::Rustls(CryptoMode::AwsLc))
                            .build_https(),
                    )
                    .load()
                    .await,
            ),
        })
    }
}

#[async_trait]
impl SecretStore for AwsSecretStore {
    async fn try_get(&self, name: &str) -> Result<Option<String>, SecretError> {
        let Some(id) = resolve_secret_id(name)? else {
            return Ok(None);
        };

        debug!(%id, %name, "fetching secret");

        Ok(Some(
            self.client
                .get_secret_value()
                .secret_id(&id)
                .send()
                .await?
                .secret_string()
                .ok_or_else(|| SecretError::new(format!("secret not found: {name}")))?
                .to_owned(),
        ))
    }
}

fn resolve_secret_id(name: &str) -> Result<Option<String>, SecretError> {
    let key = format!("{}_SECRET_NAME", name.to_uppercase());

    match env::var(&key) {
        Ok(id) => Ok(Some(id)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(SecretError::new(format!("{error}: {key}"))),
    }
}

impl<R: Debug + Send + Sync + 'static> From<SdkError<GetSecretValueError, R>> for SecretError {
    fn from(error: SdkError<GetSecretValueError, R>) -> Self {
        Self::new(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_store() {
        AwsSecretStore::try_new().await.unwrap();
    }

    mod resolve {
        use super::super::resolve_secret_id;
        use std::env;

        #[test]
        fn resolve_from_environment_variable() {
            // SAFETY: The env var name is unique to this test.
            unsafe { env::set_var("RESOLVE_TEST_SECRET_SECRET_NAME", "custom/secret") };

            assert_eq!(
                resolve_secret_id("resolve_test_secret").unwrap(),
                Some("custom/secret".to_owned()),
            );

            // SAFETY: The env var name is unique to this test.
            unsafe { env::remove_var("RESOLVE_TEST_SECRET_SECRET_NAME") };
        }

        #[test]
        fn resolve_none_for_missing_environment_variable() {
            assert_eq!(resolve_secret_id("nonexistent_secret").unwrap(), None);
        }
    }
}
