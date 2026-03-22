//! The secret store of AWS Secrets Manager.

use super::SecretError;
use crate::secret_store::SecretStore;
use async_trait::async_trait;
use aws_sdk_secretsmanager::{
    Client, error::SdkError, operation::get_secret_value::GetSecretValueError,
};
use aws_smithy_http_client::{
    Builder, HttpClientError,
    tls::{self, TlsContext, TrustStore, rustls_provider::CryptoMode},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use core::fmt::Debug;
use tracing::debug;
use webpki_root_certs::TLS_SERVER_ROOT_CERTS;

/// A secret store backed by AWS Secrets Manager.
#[derive(Debug)]
pub struct AwsSecretStore {
    client: Client,
}

impl AwsSecretStore {
    /// Creates a store using the default AWS configuration.
    pub async fn new() -> Result<Self, SecretError> {
        Ok(Self {
            client: Client::new(
                &aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .http_client(
                        Builder::new()
                            .tls_provider(tls::Provider::Rustls(CryptoMode::AwsLc))
                            .tls_context(
                                TlsContext::builder()
                                    .with_trust_store(
                                        TrustStore::empty()
                                            .with_native_roots(false)
                                            .with_pem_certificate(root_certificates_pem()),
                                    )
                                    .build()?,
                            )
                            .build_https(),
                    )
                    .load()
                    .await,
            ),
        })
    }
}

fn root_certificates_pem() -> Vec<u8> {
    let mut pem = vec![];

    for certificate in TLS_SERVER_ROOT_CERTS {
        pem.extend_from_slice(b"-----BEGIN CERTIFICATE-----\n");
        pem.extend_from_slice(STANDARD.encode(certificate.as_ref()).as_bytes());
        pem.extend_from_slice(b"\n-----END CERTIFICATE-----\n");
    }

    pem
}

#[async_trait]
impl SecretStore for AwsSecretStore {
    async fn get(&self, name: &str) -> Result<String, SecretError> {
        debug!(name, "fetching secret");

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

impl From<HttpClientError> for SecretError {
    fn from(error: HttpClientError) -> Self {
        Self::Other(error.to_string())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_store() {
        AwsSecretStore::new().await.unwrap();
    }
}
