//! An AWS KMS signer.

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
use der::{Decode, asn1::UintRef};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);
const ECDSA_P256_INTEGER_LENGTH: usize = 32;

/// An AWS KMS signer.
pub struct AwsKmsSigner {
    client: Client,
    key_arn: String,
    public_key: PublicKey,
}

impl AwsKmsSigner {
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
            // Aliases can move to other keys, but ARNs cannot.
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
impl Signer for AwsKmsSigner {
    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }

    async fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SignerError> {
        self.client
            .sign()
            .key_id(&self.key_arn)
            .message(Blob::new(message))
            .message_type(MessageType::Raw)
            .signing_algorithm(match self.public_key.algorithm() {
                KeyAlgorithm::Ed25519 => SigningAlgorithmSpec::Ed25519Sha512,
                KeyAlgorithm::EcdsaP256 => SigningAlgorithmSpec::EcdsaSha256,
            })
            .send()
            .await?
            .signature
            .ok_or_else(|| SignerError::Kms("missing signature".into()))
            .and_then(|signature| match self.public_key.algorithm() {
                KeyAlgorithm::Ed25519 => Ok(signature.into_inner()),
                KeyAlgorithm::EcdsaP256 => decode_ecdsa_signature(signature.as_ref()),
            })
    }
}

// AWS KMS encodes ECDSA signatures in DER while signers return integers of fixed lengths.
fn decode_ecdsa_signature(signature: &[u8]) -> Result<Vec<u8>, SignerError> {
    <[UintRef; 2]>::from_der(signature)
        .ok()
        .and_then(|integers| {
            integers
                .iter()
                .map(|integer| {
                    Some(
                        [
                            [0; ECDSA_P256_INTEGER_LENGTH].get(integer.as_bytes().len()..)?,
                            integer.as_bytes(),
                        ]
                        .concat(),
                    )
                })
                .collect::<Option<Vec<_>>>()
        })
        .map(|integers| integers.concat())
        .ok_or_else(|| SignerError::Kms("malformed signature".into()))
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
        test::{ECDSA_P256_KEY, ED25519_KEY},
    };
    use aws_lc_rs::{
        rand::SystemRandom,
        signature::{
            ECDSA_P256_SHA256_ASN1_SIGNING, ECDSA_P256_SHA256_FIXED, EcdsaKeyPair, KeyPair,
            UnparsedPublicKey,
        },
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
        for (pem, algorithm, kms_signature, signature) in [
            (
                &ED25519_KEY,
                "ED25519_SHA_512",
                b"bar".as_slice(),
                b"bar".to_vec(),
            ),
            (
                &ECDSA_P256_KEY,
                "ECDSA_SHA_256",
                b"\x30\x06\x02\x01\x01\x02\x01\x02",
                [[0; 31].as_slice(), &[1], &[0; 31], &[2]].concat(),
            ),
        ] {
            let (client, server) = serve(vec![
                public_key_response(pem),
                (200, json!({ "Signature": STANDARD.encode(kms_signature) })),
            ])
            .await;
            let signer = AwsKmsSigner::with_client(client, KEY_ID).await.unwrap();

            assert_eq!(
                signer.public_key(),
                LocalSigner::from_pem(pem).unwrap().public_key(),
            );
            assert_eq!(signer.sign(b"baz").await.unwrap(), signature);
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
            AwsKmsSigner::with_client(client, KEY_ID).await.err(),
            Some(SignerError::PublicKey(PublicKeyError::UnsupportedKey)),
        );
    }

    #[tokio::test]
    async fn reject_missing_key_arn() {
        let (client, _) = serve(vec![(200, json!({ "PublicKey": STANDARD.encode("foo") }))]).await;

        assert_eq!(
            AwsKmsSigner::with_client(client, KEY_ID).await.err(),
            Some(SignerError::Kms("missing key ARN".into())),
        );
    }

    #[tokio::test]
    async fn reject_missing_public_key() {
        let (client, _) = serve(vec![(200, json!({ "KeyId": KEY_ARN }))]).await;

        assert_eq!(
            AwsKmsSigner::with_client(client, KEY_ID).await.err(),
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
            AwsKmsSigner::with_client(client, KEY_ID)
                .await
                .unwrap()
                .sign(b"foo")
                .await,
            Err(SignerError::Kms("missing signature".into())),
        );
    }

    #[tokio::test]
    async fn reject_malformed_ecdsa_signature() {
        let (client, _) = serve(vec![
            public_key_response(&ECDSA_P256_KEY),
            (200, json!({ "Signature": STANDARD.encode("foo") })),
        ])
        .await;

        assert_eq!(
            AwsKmsSigner::with_client(client, KEY_ID)
                .await
                .unwrap()
                .sign(b"foo")
                .await,
            Err(SignerError::Kms("malformed signature".into())),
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
            AwsKmsSigner::with_client(client, KEY_ID).await,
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
                AwsKmsSigner::with_client(
                    create_client(&listener, Duration::from_millis(10)),
                    KEY_ID,
                ),
            )
            .await
            .unwrap(),
            Err(SignerError::Kms(message)) if message.contains("timeout"),
        ));
    }

    mod decode_ecdsa_signature {
        use super::*;

        #[test]
        fn decode_integers_of_full_length() {
            assert_eq!(
                decode_ecdsa_signature(
                    &[
                        b"\x30\x44\x02\x20".as_slice(),
                        &[0x7f; 32],
                        b"\x02\x20",
                        &[0x7f; 32],
                    ]
                    .concat(),
                )
                .unwrap(),
                [0x7f; 64],
            );
        }

        #[test]
        fn pad_short_integers() {
            assert_eq!(
                decode_ecdsa_signature(b"\x30\x06\x02\x01\x01\x02\x01\x02").unwrap(),
                [[0; 31].as_slice(), &[1], &[0; 31], &[2]].concat(),
            );
        }

        #[test]
        fn drop_leading_zeros() {
            assert_eq!(
                decode_ecdsa_signature(
                    &[
                        b"\x30\x46\x02\x21\x00".as_slice(),
                        &[0xff; 32],
                        b"\x02\x21\x00",
                        &[0xff; 32],
                    ]
                    .concat(),
                )
                .unwrap(),
                [0xff; 64],
            );
        }

        #[test]
        fn decode_verifiable_signature() {
            let key = EcdsaKeyPair::generate(&ECDSA_P256_SHA256_ASN1_SIGNING).unwrap();

            assert!(
                UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, key.public_key().as_ref())
                    .verify(
                        b"foo",
                        &decode_ecdsa_signature(
                            key.sign(&SystemRandom::new(), b"foo").unwrap().as_ref(),
                        )
                        .unwrap(),
                    )
                    .is_ok()
            );
        }

        #[test]
        fn reject_single_integer() {
            assert_eq!(
                decode_ecdsa_signature(b"\x30\x03\x02\x01\x01"),
                Err(SignerError::Kms("malformed signature".into())),
            );
        }

        #[test]
        fn reject_three_integers() {
            assert_eq!(
                decode_ecdsa_signature(b"\x30\x09\x02\x01\x01\x02\x01\x02\x02\x01\x03"),
                Err(SignerError::Kms("malformed signature".into())),
            );
        }

        #[test]
        fn reject_negative_integer() {
            assert_eq!(
                decode_ecdsa_signature(b"\x30\x06\x02\x01\x80\x02\x01\x01"),
                Err(SignerError::Kms("malformed signature".into())),
            );
        }

        #[test]
        fn reject_too_long_integer() {
            assert_eq!(
                decode_ecdsa_signature(
                    &[
                        b"\x30\x26\x02\x21\x01".as_slice(),
                        &[0; 32],
                        b"\x02\x01\x01",
                    ]
                    .concat(),
                ),
                Err(SignerError::Kms("malformed signature".into())),
            );
        }

        #[test]
        fn reject_trailing_byte() {
            assert_eq!(
                decode_ecdsa_signature(b"\x30\x06\x02\x01\x01\x02\x01\x02\x00"),
                Err(SignerError::Kms("malformed signature".into())),
            );
        }
    }
}
