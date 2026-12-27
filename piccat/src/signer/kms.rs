//! A signer with a key in AWS KMS.

use super::{Signer, SignerError};
use crate::{KeyAlgorithm, PublicKey};
use async_trait::async_trait;
use aws_config::{BehaviorVersion, timeout::TimeoutConfig};
use aws_sdk_kms::{
    Client,
    error::{DisplayErrorContext, SdkError},
    primitives::Blob,
    types::{MessageType, SigningAlgorithmSpec},
};
use aws_smithy_http_client::{
    Builder,
    tls::{self, rustls_provider::CryptoMode},
};
use core::{error::Error, fmt::Debug, time::Duration};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

/// A signer with a key in AWS KMS.
#[derive(Debug)]
pub struct KmsSigner {
    client: Client,
    key_id: String,
    public_key: PublicKey,
}

impl KmsSigner {
    /// Creates a signer.
    pub async fn try_new(key_id: &str) -> Result<Self, SignerError> {
        Self::with_client(
            Client::new(
                &aws_config::defaults(BehaviorVersion::latest())
                    .http_client(
                        Builder::new()
                            .tls_provider(tls::Provider::Rustls(CryptoMode::AwsLc))
                            .build_https(),
                    )
                    .timeout_config(
                        TimeoutConfig::builder()
                            .operation_timeout(OPERATION_TIMEOUT)
                            .build(),
                    )
                    .load()
                    .await,
            ),
            key_id,
        )
        .await
    }

    async fn with_client(client: Client, key_id: &str) -> Result<Self, SignerError> {
        Ok(Self {
            public_key: PublicKey::from_der(
                client
                    .get_public_key()
                    .key_id(key_id)
                    .send()
                    .await?
                    .public_key
                    .ok_or_else(|| SignerError::Kms("missing public key".into()))?
                    .into_inner(),
            )?,
            client,
            key_id: key_id.into(),
        })
    }
}

#[async_trait]
impl Signer for KmsSigner {
    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }

    async fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SignerError> {
        Ok(self
            .client
            .sign()
            .key_id(&self.key_id)
            .message(Blob::new(message))
            .message_type(MessageType::Raw)
            .signing_algorithm(match self.public_key.algorithm() {
                KeyAlgorithm::Ed25519 => SigningAlgorithmSpec::Ed25519Sha512,
                KeyAlgorithm::MlDsa65 => SigningAlgorithmSpec::MlDsaShake256,
            })
            .send()
            .await?
            .signature
            .ok_or_else(|| SignerError::Kms("missing signature".into()))?
            .into_inner())
    }
}

impl<E: Error + 'static, R: Debug> From<SdkError<E, R>> for SignerError {
    fn from(error: SdkError<E, R>) -> Self {
        Self::Kms(DisplayErrorContext(error).to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LocalSigner, PublicKeyError,
        test::{ED25519_KEY, ML_DSA_65_KEY},
    };
    use aws_sdk_kms::config::{BehaviorVersion, Credentials, Region};
    use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
    use aws_smithy_types::body::SdkBody;
    use base64::{Engine, engine::general_purpose::STANDARD};
    use http::{Request, Response};
    use serde_json::{Value, from_slice, json};

    const KEY_ID: &str = "foo";

    fn create_client(
        responses: impl IntoIterator<Item = (u16, Value)>,
    ) -> (Client, StaticReplayClient) {
        let http_client = StaticReplayClient::new(
            responses
                .into_iter()
                .map(|(status, response)| {
                    ReplayEvent::new(
                        Request::new(SdkBody::empty()),
                        Response::builder()
                            .status(status)
                            .body(SdkBody::from(response.to_string()))
                            .unwrap(),
                    )
                })
                .collect(),
        );

        (
            Client::from_conf(
                aws_sdk_kms::Config::builder()
                    .behavior_version(BehaviorVersion::latest())
                    .credentials_provider(Credentials::new("foo", "bar", None, None, "test"))
                    .http_client(http_client.clone())
                    .region(Region::new("us-east-1"))
                    .build(),
            ),
            http_client,
        )
    }

    // Returns targets and bodies of requests.
    fn requests(http_client: &StaticReplayClient) -> Vec<(String, Value)> {
        http_client
            .actual_requests()
            .map(|request| {
                (
                    request.headers().get("x-amz-target").unwrap().into(),
                    from_slice(request.body().bytes().unwrap()).unwrap(),
                )
            })
            .collect()
    }

    fn public_key_response(pem: &[u8]) -> (u16, Value) {
        (
            200,
            json!({
                "KeyId": KEY_ID,
                "PublicKey": STANDARD.encode(
                    LocalSigner::from_pem(pem).unwrap().public_key().der()
                ),
            }),
        )
    }

    #[tokio::test]
    async fn sign_message() {
        for (pem, algorithm) in [
            (&ED25519_KEY, "ED25519_SHA_512"),
            (&ML_DSA_65_KEY, "ML_DSA_SHAKE_256"),
        ] {
            let (client, http_client) = create_client([
                public_key_response(pem),
                (200, json!({ "Signature": STANDARD.encode("bar") })),
            ]);
            let signer = KmsSigner::with_client(client, KEY_ID).await.unwrap();

            assert_eq!(
                signer.public_key(),
                LocalSigner::from_pem(pem).unwrap().public_key(),
            );
            assert_eq!(signer.sign(b"baz").await.unwrap(), b"bar");
            assert_eq!(
                requests(&http_client),
                [
                    (
                        "TrentService.GetPublicKey".to_owned(),
                        json!({ "KeyId": KEY_ID }),
                    ),
                    (
                        "TrentService.Sign".to_owned(),
                        json!({
                            "KeyId": KEY_ID,
                            "Message": STANDARD.encode("baz"),
                            "MessageType": "RAW",
                            "SigningAlgorithm": algorithm,
                        }),
                    ),
                ],
            );
        }
    }

    #[tokio::test]
    async fn reject_unsupported_public_key() {
        let (client, _) = create_client([(
            200,
            json!({ "KeyId": KEY_ID, "PublicKey": STANDARD.encode("foo") }),
        )]);

        assert_eq!(
            KmsSigner::with_client(client, KEY_ID).await.err(),
            Some(SignerError::PublicKey(PublicKeyError::UnsupportedKey)),
        );
    }

    #[tokio::test]
    async fn reject_missing_public_key() {
        let (client, _) = create_client([(200, json!({ "KeyId": KEY_ID }))]);

        assert_eq!(
            KmsSigner::with_client(client, KEY_ID).await.err(),
            Some(SignerError::Kms("missing public key".into())),
        );
    }

    #[tokio::test]
    async fn reject_missing_signature() {
        let (client, _) = create_client([
            public_key_response(&ED25519_KEY),
            (200, json!({ "KeyId": KEY_ID })),
        ]);

        assert_eq!(
            KmsSigner::with_client(client, KEY_ID)
                .await
                .unwrap()
                .sign(b"foo")
                .await,
            Err(SignerError::Kms("missing signature".into())),
        );
    }

    #[tokio::test]
    async fn describe_service_error() {
        let (client, _) = create_client([(
            400,
            json!({ "__type": "AccessDeniedException", "message": "not authorized" }),
        )]);

        assert!(matches!(
            KmsSigner::with_client(client, KEY_ID).await,
            Err(SignerError::Kms(message)) if message.contains("not authorized"),
        ));
    }
}
