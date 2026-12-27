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
    key_arn: String,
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
                    .timeout_config(timeout_config(OPERATION_TIMEOUT))
                    .load()
                    .await,
            ),
            key_id,
        )
        .await
    }

    async fn with_client(client: Client, key_id: &str) -> Result<Self, SignerError> {
        let output = client.get_public_key().key_id(key_id).send().await?;

        Ok(Self {
            client,
            // Aliases can move to other keys, but the ARN always refers to the key of the
            // public key.
            key_arn: output
                .key_id
                .ok_or_else(|| SignerError::Kms("missing key ARN".into()))?,
            public_key: PublicKey::from_der(
                output
                    .public_key
                    .ok_or_else(|| SignerError::Kms("missing public key".into()))?
                    .into_inner(),
            )?,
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
            .key_id(&self.key_arn)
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

fn timeout_config(timeout: Duration) -> TimeoutConfig {
    TimeoutConfig::builder().operation_timeout(timeout).build()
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
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        spawn,
        task::JoinHandle,
        time::timeout,
    };

    const KEY_ID: &str = "alias/foo";
    const KEY_ARN: &str = "arn:aws:kms:us-east-1:111122223333:key/foo";
    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    fn create_client(listener: &TcpListener, timeout: Duration) -> Client {
        Client::from_conf(
            aws_sdk_kms::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .credentials_provider(Credentials::new("foo", "bar", None, None, "test"))
                .endpoint_url(format!("http://{}", listener.local_addr().unwrap()))
                .http_client(Builder::new().build_http())
                .region(Region::new("us-east-1"))
                .timeout_config(timeout_config(timeout))
                .build(),
        )
    }

    // Serves responses in order and returns targets and bodies of their requests.
    async fn serve(responses: Vec<(u16, Value)>) -> (Client, JoinHandle<Vec<(String, Value)>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

        (
            create_client(&listener, OPERATION_TIMEOUT),
            spawn(async move {
                let mut requests = vec![];

                for (status, response) in responses {
                    let mut stream = BufReader::new(listener.accept().await.unwrap().0);
                    let mut length = 0;
                    let mut target = String::new();

                    loop {
                        let mut line = String::new();
                        stream.read_line(&mut line).await.unwrap();

                        let Some((key, value)) = line.trim_end().split_once(": ") else {
                            if line.trim_end().is_empty() {
                                break;
                            }

                            continue;
                        };

                        match key.to_lowercase().as_str() {
                            "content-length" => length = value.parse().unwrap(),
                            "x-amz-target" => target = value.into(),
                            _ => {}
                        }
                    }

                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).await.unwrap();
                    requests.push((target, serde_json::from_slice(&body).unwrap()));

                    let response = response.to_string();
                    stream
                        .write_all(
                            format!(
                                "HTTP/1.1 {status} Foo\r\nconnection: close\r\ncontent-type: \
                                 application/x-amz-json-1.1\r\ncontent-length: {}\r\n\r\n{response}",
                                response.len()
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                }

                requests
            }),
        )
    }

    fn public_key_response(pem: &[u8]) -> (u16, Value) {
        (
            200,
            json!({
                "KeyId": KEY_ARN,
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
            let (client, server) = serve(vec![
                public_key_response(pem),
                (200, json!({ "Signature": STANDARD.encode("bar") })),
            ])
            .await;
            let signer = KmsSigner::with_client(client, KEY_ID).await.unwrap();

            assert_eq!(
                signer.public_key(),
                LocalSigner::from_pem(pem).unwrap().public_key(),
            );
            assert_eq!(signer.sign(b"baz").await.unwrap(), b"bar");
            assert_eq!(
                server.await.unwrap(),
                [
                    (
                        "TrentService.GetPublicKey".to_owned(),
                        json!({ "KeyId": KEY_ID }),
                    ),
                    (
                        "TrentService.Sign".to_owned(),
                        json!({
                            "KeyId": KEY_ARN,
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
        let (client, _) = serve(vec![(
            200,
            json!({ "KeyId": KEY_ARN, "PublicKey": STANDARD.encode("foo") }),
        )])
        .await;

        assert_eq!(
            KmsSigner::with_client(client, KEY_ID).await.err(),
            Some(SignerError::PublicKey(PublicKeyError::UnsupportedKey)),
        );
    }

    #[tokio::test]
    async fn reject_missing_key_arn() {
        let (client, _) = serve(vec![(200, json!({ "PublicKey": STANDARD.encode("foo") }))]).await;

        assert_eq!(
            KmsSigner::with_client(client, KEY_ID).await.err(),
            Some(SignerError::Kms("missing key ARN".into())),
        );
    }

    #[tokio::test]
    async fn reject_missing_public_key() {
        let (client, _) = serve(vec![(200, json!({ "KeyId": KEY_ARN }))]).await;

        assert_eq!(
            KmsSigner::with_client(client, KEY_ID).await.err(),
            Some(SignerError::Kms("missing public key".into())),
        );
    }

    #[tokio::test]
    async fn reject_missing_signature() {
        let (client, _) = serve(vec![
            public_key_response(&ED25519_KEY),
            (200, json!({ "KeyId": KEY_ARN })),
        ])
        .await;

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
        let (client, _) = serve(vec![(
            400,
            json!({ "__type": "AccessDeniedException", "message": "not authorized" }),
        )])
        .await;

        assert!(matches!(
            KmsSigner::with_client(client, KEY_ID).await,
            Err(SignerError::Kms(message)) if message.contains("not authorized"),
        ));
    }

    #[tokio::test]
    async fn time_out_unresponsive_service() {
        // This listener never accepts connections.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

        assert!(matches!(
            timeout(
                TEST_TIMEOUT,
                KmsSigner::with_client(
                    create_client(&listener, Duration::from_millis(10)),
                    KEY_ID,
                ),
            )
            .await
            .unwrap(),
            Err(SignerError::Kms(message)) if message.contains("timeout"),
        ));
    }
}
