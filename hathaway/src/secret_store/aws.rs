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
    namespace: Option<String>,
}

impl AwsSecretStore {
    /// Creates a store.
    pub async fn new(namespace: Option<String>) -> Result<Self, SecretError> {
        Ok(Self {
            namespace,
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
        let id = if let Some(namespace) = &self.namespace {
            format!("{namespace}/{name}")
        } else {
            name.to_owned()
        };

        debug!(%id, "fetching secret");

        self.client
            .get_secret_value()
            .secret_id(&id)
            .send()
            .await?
            .secret_string()
            .ok_or_else(|| SecretError::new(format!("secret not found: {name}")))
            .map(String::from)
    }
}

impl From<HttpClientError> for SecretError {
    fn from(error: HttpClientError) -> Self {
        Self::new(error)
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
        AwsSecretStore::new(None).await.unwrap();
    }

    #[tokio::test]
    async fn create_store_with_namespace() {
        AwsSecretStore::new(Some("production".into()))
            .await
            .unwrap();
    }
}
