//! A client token.

use super::{
    authentication::AuthenticationError,
    conversion::{decode_timestamp, encode_timestamp},
    proto,
};
use crate::{ClientId, PublicKey, Signer, SignerError};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jiff::{SignedDuration, Timestamp};
use prost::Message;

// Signatures cover this tag so that nobody can pass off signatures for other purposes as tokens.
const DOMAIN_TAG: &[u8] = b"piccat client token v1\0";
const LIFETIME: SignedDuration = SignedDuration::from_mins(5);
const MAX_CLOCK_DIFFERENCE: SignedDuration = SignedDuration::from_secs(30);

/// Signs a token.
pub async fn sign_token(
    signer: &(dyn Signer + Send + Sync),
    audience: &str,
    now: Timestamp,
) -> Result<String, SignerError> {
    sign_payload(
        signer,
        &proto::ClientTokenPayload {
            public_key: signer.public_key().der().into(),
            audience: audience.into(),
            issued_at: Some(encode_timestamp(now)),
            expires_at: Some(encode_timestamp(now + LIFETIME)),
        },
    )
    .await
}

/// Verifies a token.
///
/// The returned client is not necessarily registered.
pub fn verify_token(
    token: &str,
    audience: &str,
    now: Timestamp,
) -> Result<ClientId, AuthenticationError> {
    let token = proto::ClientToken::decode(URL_SAFE_NO_PAD.decode(token)?.as_slice())?;
    let payload = proto::ClientTokenPayload::decode(token.payload.as_slice())?;
    let public_key = PublicKey::from_der(payload.public_key)?;

    public_key.verify(&signed_message(&token.payload), &token.signature)?;

    if payload.audience != audience {
        return Err(AuthenticationError::WrongAudience);
    }

    let issued_at = decode_timestamp(
        payload
            .issued_at
            .ok_or(AuthenticationError::MalformedToken)?,
    )?;
    let expires_at = decode_timestamp(
        payload
            .expires_at
            .ok_or(AuthenticationError::MalformedToken)?,
    )?;

    if expires_at <= issued_at || expires_at.duration_since(issued_at) > LIFETIME {
        Err(AuthenticationError::InvalidLifetime)
    } else if issued_at.duration_since(now) > MAX_CLOCK_DIFFERENCE {
        Err(AuthenticationError::TokenNotYetValid)
    } else if now.duration_since(expires_at) >= MAX_CLOCK_DIFFERENCE {
        Err(AuthenticationError::TokenExpired)
    } else {
        Ok(public_key.client_id())
    }
}

async fn sign_payload(
    signer: &(dyn Signer + Send + Sync),
    payload: &proto::ClientTokenPayload,
) -> Result<String, SignerError> {
    let payload = payload.encode_to_vec();
    let signature = signer.sign(&signed_message(&payload)).await?;

    Ok(encode_token(&proto::ClientToken { payload, signature }))
}

fn encode_token(token: &proto::ClientToken) -> String {
    URL_SAFE_NO_PAD.encode(token.encode_to_vec())
}

fn signed_message(payload: &[u8]) -> Vec<u8> {
    [DOMAIN_TAG, payload].concat()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LocalSigner, PublicKeyError, StubSigner,
        test::{
            ED25519_CLIENT_ID, ED25519_KEY, ED25519_TOKEN, ML_DSA_65_CLIENT_ID, ML_DSA_65_KEY,
            ML_DSA_65_TOKEN,
        },
    };

    const AUDIENCE: &str = "piccat";

    fn issue_time() -> Timestamp {
        "2026-01-01T00:00:00Z".parse().unwrap()
    }

    fn seconds(seconds: i64) -> SignedDuration {
        SignedDuration::from_secs(seconds)
    }

    fn sample_payload() -> proto::ClientTokenPayload {
        proto::ClientTokenPayload {
            public_key: signer().public_key().der().into(),
            audience: AUDIENCE.into(),
            issued_at: Some(encode_timestamp(issue_time())),
            expires_at: Some(encode_timestamp(issue_time() + LIFETIME)),
        }
    }

    fn signer() -> LocalSigner {
        LocalSigner::from_pem(&ED25519_KEY).unwrap()
    }

    fn decode_token(token: &str) -> proto::ClientToken {
        proto::ClientToken::decode(URL_SAFE_NO_PAD.decode(token).unwrap().as_slice()).unwrap()
    }

    fn verify(token: &str) -> Result<ClientId, AuthenticationError> {
        verify_token(token, AUDIENCE, issue_time())
    }

    async fn verify_payload(
        payload: &proto::ClientTokenPayload,
    ) -> Result<ClientId, AuthenticationError> {
        verify(&sign_payload(&signer(), payload).await.unwrap())
    }

    #[tokio::test]
    async fn verify_signed_token() {
        for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
            let signer = LocalSigner::from_pem(pem).unwrap();

            assert_eq!(
                verify(&sign_token(&signer, AUDIENCE, issue_time()).await.unwrap()),
                Ok(signer.public_key().client_id()),
            );
        }
    }

    // The tokens are encoded by `protoc` and signed by OpenSSL.
    #[test]
    fn verify_token_of_openssl() {
        for (token, id) in [
            (ED25519_TOKEN, ED25519_CLIENT_ID),
            (ML_DSA_65_TOKEN, ML_DSA_65_CLIENT_ID),
        ] {
            assert_eq!(verify(token).unwrap().to_string(), id);
        }
    }

    #[tokio::test]
    async fn encode_token_equal_to_one_of_protoc() {
        for token in [ED25519_TOKEN, ML_DSA_65_TOKEN] {
            let proto::ClientToken { payload, signature } = decode_token(token);

            assert_eq!(
                sign_token(
                    &StubSigner::new(
                        PublicKey::from_der(
                            proto::ClientTokenPayload::decode(payload.as_slice())
                                .unwrap()
                                .public_key
                        )
                        .unwrap(),
                        [Ok(signature)],
                    ),
                    AUDIENCE,
                    issue_time(),
                )
                .await
                .unwrap(),
                token,
            );
        }
    }

    #[test]
    fn reject_other_audience() {
        for audience in ["", "Piccat", "piccat ", "foo"] {
            assert_eq!(
                verify_token(ED25519_TOKEN, audience, issue_time()),
                Err(AuthenticationError::WrongAudience),
            );
        }
    }

    mod time {
        use super::*;

        #[test]
        fn accept_token_within_clock_difference() {
            for time in [
                issue_time() - seconds(30),
                issue_time() + LIFETIME,
                issue_time() + LIFETIME + seconds(29),
            ] {
                assert!(verify_token(ED25519_TOKEN, AUDIENCE, time).is_ok());
            }
        }

        #[test]
        fn reject_token_not_yet_valid() {
            for time in [
                issue_time() - seconds(30) - SignedDuration::from_nanos(1),
                Timestamp::MIN,
            ] {
                assert_eq!(
                    verify_token(ED25519_TOKEN, AUDIENCE, time),
                    Err(AuthenticationError::TokenNotYetValid),
                );
            }
        }

        #[test]
        fn reject_expired_token() {
            for time in [issue_time() + LIFETIME + seconds(30), Timestamp::MAX] {
                assert_eq!(
                    verify_token(ED25519_TOKEN, AUDIENCE, time),
                    Err(AuthenticationError::TokenExpired),
                );
            }
        }

        #[tokio::test]
        async fn accept_shorter_lifetime() {
            assert!(
                verify_payload(&proto::ClientTokenPayload {
                    expires_at: Some(encode_timestamp(issue_time() + seconds(1))),
                    ..sample_payload()
                })
                .await
                .is_ok()
            );
        }

        #[tokio::test]
        async fn reject_invalid_lifetime() {
            for expires_at in [
                issue_time() + LIFETIME + SignedDuration::from_nanos(1),
                Timestamp::MAX,
                issue_time(),
                issue_time() - seconds(1),
            ] {
                assert_eq!(
                    verify_payload(&proto::ClientTokenPayload {
                        expires_at: Some(encode_timestamp(expires_at)),
                        ..sample_payload()
                    })
                    .await,
                    Err(AuthenticationError::InvalidLifetime),
                );
            }
        }

        #[tokio::test]
        async fn reject_missing_or_malformed_time() {
            for time in [
                None,
                Some(prost_types::Timestamp {
                    seconds: i64::MAX,
                    nanos: 0,
                }),
                Some(prost_types::Timestamp {
                    seconds: 0,
                    nanos: -1,
                }),
            ] {
                for payload in [
                    proto::ClientTokenPayload {
                        issued_at: time,
                        ..sample_payload()
                    },
                    proto::ClientTokenPayload {
                        expires_at: time,
                        ..sample_payload()
                    },
                ] {
                    assert_eq!(
                        verify_payload(&payload).await,
                        Err(AuthenticationError::MalformedToken),
                    );
                }
            }
        }
    }

    mod signature {
        use super::*;

        const INVALID_SIGNATURE: AuthenticationError =
            AuthenticationError::PublicKey(PublicKeyError::InvalidSignature);

        #[test]
        fn reject_tampered_signature() {
            for token in [ED25519_TOKEN, ML_DSA_65_TOKEN] {
                let mut token = decode_token(token);
                token.signature[0] ^= 1;

                assert_eq!(verify(&encode_token(&token)), Err(INVALID_SIGNATURE));
            }
        }

        #[test]
        fn reject_tampered_payload() {
            for token in [ED25519_TOKEN, ML_DSA_65_TOKEN] {
                let token = decode_token(token);
                let payload = proto::ClientTokenPayload::decode(token.payload.as_slice()).unwrap();

                for payload in [
                    proto::ClientTokenPayload {
                        audience: "foo".into(),
                        ..payload.clone()
                    },
                    proto::ClientTokenPayload {
                        expires_at: Some(encode_timestamp(issue_time() + seconds(1))),
                        ..payload
                    },
                ] {
                    assert_eq!(
                        verify(&encode_token(&proto::ClientToken {
                            payload: payload.encode_to_vec(),
                            signature: token.signature.clone(),
                        })),
                        Err(INVALID_SIGNATURE),
                    );
                }
            }
        }

        #[test]
        fn reject_re_encoded_payload() {
            let token = decode_token(ED25519_TOKEN);

            assert_eq!(
                verify(&encode_token(&proto::ClientToken {
                    // An unknown field leaves all the known fields unchanged.
                    payload: [token.payload.as_slice(), &[0x28, 0x01]].concat(),
                    signature: token.signature,
                })),
                Err(INVALID_SIGNATURE),
            );
        }

        #[tokio::test]
        async fn reject_other_public_key() {
            assert_eq!(
                verify_payload(&proto::ClientTokenPayload {
                    public_key: LocalSigner::from_pem(&ML_DSA_65_KEY)
                        .unwrap()
                        .public_key()
                        .der()
                        .into(),
                    ..sample_payload()
                })
                .await,
                Err(INVALID_SIGNATURE),
            );
        }

        #[tokio::test]
        async fn reject_other_domain_tag() {
            let payload = sample_payload().encode_to_vec();

            for tag in [b"".as_slice(), b"piccat client token v2\0"] {
                assert_eq!(
                    verify(&encode_token(&proto::ClientToken {
                        signature: signer().sign(&[tag, &payload].concat()).await.unwrap(),
                        payload: payload.clone(),
                    })),
                    Err(INVALID_SIGNATURE),
                );
            }
        }
    }

    mod format {
        use super::*;

        #[tokio::test]
        async fn reject_unsupported_public_key() {
            for public_key in [
                vec![],
                b"foo".into(),
                [signer().public_key().der(), &[0]].concat(),
            ] {
                assert_eq!(
                    verify_payload(&proto::ClientTokenPayload {
                        public_key,
                        ..sample_payload()
                    })
                    .await,
                    Err(AuthenticationError::PublicKey(
                        PublicKeyError::UnsupportedKey
                    )),
                );
            }
        }

        #[test]
        fn reject_malformed_encoding() {
            for token in [
                "foo!".into(),
                format!("{ED25519_TOKEN}="),
                format!(" {ED25519_TOKEN}"),
                URL_SAFE_NO_PAD.encode("foo"),
                encode_token(&proto::ClientToken {
                    payload: b"foo".into(),
                    signature: vec![],
                }),
            ] {
                assert_eq!(verify(&token), Err(AuthenticationError::MalformedToken));
            }
        }

        #[test]
        fn reject_empty_token() {
            assert_eq!(
                verify(""),
                Err(AuthenticationError::PublicKey(
                    PublicKeyError::UnsupportedKey
                )),
            );
        }
    }
}
