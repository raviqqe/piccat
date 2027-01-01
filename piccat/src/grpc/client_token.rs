//! A client token.

mod error;
mod serialized;

pub use self::error::ClientTokenError;
use self::serialized::SerializedClaims;
use crate::ClientId;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jiff::{SignedDuration, Timestamp};
use jsonwebtoken::{Algorithm, DecodingKey, Header, TokenData, Validation, decode, decode_header};
use piccat_core::{KeyAlgorithm, PublicKey, Signer, SignerError};
use serde_json::json;

/// A prefix of a token in authorization metadata.
pub const TOKEN_PREFIX: &str = "Bearer ";

const TOKEN_TYPE: &str = "piccat-client+jwt";
const LIFETIME: SignedDuration = SignedDuration::from_mins(5);
const MAX_CLOCK_DIFFERENCE: SignedDuration = SignedDuration::from_secs(30);

/// Signs a token.
pub async fn sign_token(
    signer: &(dyn Signer + Send + Sync),
    now: Timestamp,
) -> Result<String, SignerError> {
    let key = signer.public_key();

    sign_input(
        signer,
        &[
            json!(Header {
                typ: Some(TOKEN_TYPE.into()),
                kid: Some(ClientId::from(key).to_string()),
                ..Header::new(signature_algorithm(key.algorithm()))
            }),
            json!(SerializedClaims {
                iat: now,
                exp: now + LIFETIME,
            }),
        ]
        .map(|part| URL_SAFE_NO_PAD.encode(part.to_string()))
        .join("."),
    )
    .await
}

/// Decodes a client ID of a token.
pub fn decode_client_id(token: &str) -> Result<ClientId, ClientTokenError> {
    Ok(decode_header(token)?
        .kid
        .ok_or(ClientTokenError::MissingClientId)?
        .parse()?)
}

/// Verifies a token.
pub fn verify_token(token: &str, key: &PublicKey, now: Timestamp) -> Result<(), ClientTokenError> {
    let TokenData { header, claims } = decode::<SerializedClaims>(
        token,
        // Only the AWS-LC backend of the library accepts keys in this encoding as well as raw keys.
        &match key.algorithm() {
            KeyAlgorithm::EcdsaP256 => DecodingKey::from_ec_der(key.der()),
            KeyAlgorithm::Ed25519 => DecodingKey::from_ed_der(key.der()),
        },
        // The library checks times against the system clock only.
        &Validation {
            validate_exp: false,
            ..Validation::new(signature_algorithm(key.algorithm()))
        },
    )?;

    if header.typ.as_deref() != Some(TOKEN_TYPE) {
        Err(ClientTokenError::InvalidType)
    } else if claims.exp <= claims.iat || claims.exp.duration_since(claims.iat) > LIFETIME {
        Err(ClientTokenError::InvalidLifetime)
    } else if claims.iat.duration_since(now) > MAX_CLOCK_DIFFERENCE {
        Err(ClientTokenError::NotYetValid)
    } else if now.duration_since(claims.exp) >= MAX_CLOCK_DIFFERENCE {
        Err(ClientTokenError::Expired)
    } else {
        Ok(())
    }
}

async fn sign_input(
    signer: &(dyn Signer + Send + Sync),
    input: &str,
) -> Result<String, SignerError> {
    Ok(format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(signer.sign(input.as_bytes()).await?)
    ))
}

const fn signature_algorithm(algorithm: KeyAlgorithm) -> Algorithm {
    match algorithm {
        KeyAlgorithm::EcdsaP256 => Algorithm::ES256,
        KeyAlgorithm::Ed25519 => Algorithm::EdDSA,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ClientIdError,
        test::{create_token, issue_time},
    };
    use aws_lc_rs::{
        encoding::AsDer,
        hmac,
        rand::SystemRandom,
        signature::{
            ECDSA_P256_SHA256_ASN1_SIGNING, ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair,
            Ed25519KeyPair, KeyPair,
        },
    };
    use jsonwebtoken::errors::ErrorKind;
    use piccat_core::{
        LocalSigner,
        test::{ECDSA_P256_KEY, ED25519_KEY, generate_key},
    };
    use serde_json::{Value, from_slice};

    fn seconds(seconds: i64) -> SignedDuration {
        SignedDuration::from_secs(seconds)
    }

    fn signers() -> [LocalSigner; 2] {
        [&ECDSA_P256_KEY, &ED25519_KEY].map(|key| LocalSigner::from_pem(key).unwrap())
    }

    fn signer() -> LocalSigner {
        LocalSigner::from_pem(&ED25519_KEY).unwrap()
    }

    fn sample_header(key: &PublicKey) -> Value {
        json!({
            "alg": match key.algorithm() {
                KeyAlgorithm::EcdsaP256 => "ES256",
                KeyAlgorithm::Ed25519 => "EdDSA",
            },
            "typ": "piccat-client+jwt",
            "kid": ClientId::from(key).to_string(),
        })
    }

    fn sample_claims() -> Value {
        json!({ "iat": 1_767_225_600, "exp": 1_767_225_900 })
    }

    fn set_member(mut object: Value, name: &str, value: impl Into<Value>) -> Value {
        object[name] = value.into();

        object
    }

    fn remove_member(mut object: Value, name: &str) -> Value {
        object.as_object_mut().unwrap().remove(name);

        object
    }

    fn encode_token(parts: &[&[u8]]) -> String {
        parts
            .iter()
            .map(|part| URL_SAFE_NO_PAD.encode(part))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn decode_token(token: &str) -> [Vec<u8>; 3] {
        split_token(token).map(|part| URL_SAFE_NO_PAD.decode(part).unwrap())
    }

    fn split_token(token: &str) -> [&str; 3] {
        token.split('.').collect::<Vec<_>>().try_into().unwrap()
    }

    fn decode_json(json: &[u8]) -> Value {
        from_slice(json).unwrap()
    }

    async fn sign(signer: &LocalSigner, input: &str) -> String {
        sign_input(signer, input).await.unwrap()
    }

    async fn sign_parts(signer: &LocalSigner, header: &str, claims: &str) -> String {
        sign(
            signer,
            &encode_token(&[header.as_bytes(), claims.as_bytes()]),
        )
        .await
    }

    async fn sign_claims(claims: &str) -> String {
        sign_parts(
            &signer(),
            &sample_header(signer().public_key()).to_string(),
            claims,
        )
        .await
    }

    async fn sign_header(signer: &LocalSigner, header: &Value) -> String {
        sign_parts(signer, &header.to_string(), &sample_claims().to_string()).await
    }

    fn sign_header_with<T: AsRef<[u8]>>(header: &Value, sign: impl FnOnce(&[u8]) -> T) -> String {
        let input = encode_token(&[
            header.to_string().as_bytes(),
            sample_claims().to_string().as_bytes(),
        ]);

        format!("{input}.{}", URL_SAFE_NO_PAD.encode(sign(input.as_bytes())))
    }

    fn verify(token: &str, key: &PublicKey) -> Result<(), ClientTokenError> {
        verify_token(token, key, issue_time())
    }

    async fn verify_parts(
        signer: &LocalSigner,
        header: &str,
        claims: &str,
    ) -> Result<(), ClientTokenError> {
        verify(
            &sign_parts(signer, header, claims).await,
            signer.public_key(),
        )
    }

    async fn verify_header(signer: &LocalSigner, header: &Value) -> Result<(), ClientTokenError> {
        verify(&sign_header(signer, header).await, signer.public_key())
    }

    async fn verify_claims(claims: &Value) -> Result<(), ClientTokenError> {
        verify(
            &sign_claims(&claims.to_string()).await,
            signer().public_key(),
        )
    }

    fn extract_error_kind<T>(result: Result<T, ClientTokenError>) -> Option<ErrorKind> {
        match result {
            Err(ClientTokenError::Jwt(error)) => Some(error.into_kind()),
            _ => None,
        }
    }

    #[tokio::test]
    async fn verify_signed_token() {
        for signer in signers() {
            assert_eq!(
                verify(
                    &sign_token(&signer, issue_time()).await.unwrap(),
                    signer.public_key(),
                ),
                Ok(()),
            );
        }
    }

    #[tokio::test]
    async fn verify_sample_token() {
        for signer in signers() {
            assert_eq!(
                verify_header(&signer, &sample_header(signer.public_key())).await,
                Ok(()),
            );
        }
    }

    #[tokio::test]
    async fn sign_header_and_claims() {
        for signer in signers() {
            let [parts @ .., signature] =
                decode_token(&sign_token(&signer, issue_time()).await.unwrap());

            assert_eq!(
                parts.map(|part| decode_json(&part)),
                [sample_header(signer.public_key()), sample_claims()],
            );
            assert_eq!(signature.len(), 64);
        }
    }

    #[tokio::test]
    async fn sign_time_in_whole_seconds() {
        let [_, claims, _] = decode_token(
            &create_token(
                &ED25519_KEY,
                issue_time() + SignedDuration::from_millis(999),
            )
            .await,
        );

        assert_eq!(decode_json(&claims), sample_claims());
    }

    mod claims {
        use super::*;

        #[tokio::test]
        async fn accept_token_within_clock_difference() {
            let token = create_token(&ED25519_KEY, issue_time()).await;

            for time in [
                issue_time() - seconds(30),
                issue_time() + LIFETIME,
                issue_time() + LIFETIME + seconds(29),
            ] {
                assert!(verify_token(&token, signer().public_key(), time).is_ok());
            }
        }

        #[tokio::test]
        async fn accept_token_after_system_time() {
            let time = Timestamp::MAX - LIFETIME;

            assert!(
                verify_token(
                    &create_token(&ED25519_KEY, time).await,
                    signer().public_key(),
                    time,
                )
                .is_ok()
            );
        }

        #[tokio::test]
        async fn reject_token_not_yet_valid() {
            let token = create_token(&ED25519_KEY, issue_time()).await;

            for time in [
                issue_time() - seconds(30) - SignedDuration::from_nanos(1),
                Timestamp::MIN,
            ] {
                assert_eq!(
                    verify_token(&token, signer().public_key(), time),
                    Err(ClientTokenError::NotYetValid),
                );
            }
        }

        #[tokio::test]
        async fn reject_expired_token() {
            let token = create_token(&ED25519_KEY, issue_time()).await;

            for time in [issue_time() + LIFETIME + seconds(30), Timestamp::MAX] {
                assert_eq!(
                    verify_token(&token, signer().public_key(), time),
                    Err(ClientTokenError::Expired),
                );
            }
        }

        #[tokio::test]
        async fn accept_shorter_lifetime() {
            assert!(
                verify_claims(&set_member(
                    sample_claims(),
                    "exp",
                    (issue_time() + seconds(1)).as_second(),
                ))
                .await
                .is_ok()
            );
        }

        #[tokio::test]
        async fn reject_invalid_lifetime() {
            for expires_at in [
                issue_time() + LIFETIME + seconds(1),
                Timestamp::MAX,
                issue_time(),
                issue_time() - seconds(1),
            ] {
                assert_eq!(
                    verify_claims(&set_member(sample_claims(), "exp", expires_at.as_second()))
                        .await,
                    Err(ClientTokenError::InvalidLifetime),
                );
            }
        }

        #[tokio::test]
        async fn accept_unknown_claim() {
            for (name, value) in [
                ("iss", json!("foo")),
                ("sub", json!("foo")),
                ("nbf", json!(Timestamp::MAX.as_second())),
                ("jti", json!("foo")),
                ("foo", json!({ "bar": [42] })),
            ] {
                assert!(
                    verify_claims(&set_member(sample_claims(), name, value))
                        .await
                        .is_ok()
                );
            }
        }

        #[tokio::test]
        async fn reject_audience() {
            for audience in [json!("foo"), json!(["foo"]), json!(["foo", "bar"])] {
                assert_eq!(
                    verify_claims(&set_member(sample_claims(), "aud", audience)).await,
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidAudience.into())),
                );
            }
        }

        #[tokio::test]
        async fn reject_missing_time() {
            for name in ["iat", "exp"] {
                for claims in [
                    remove_member(sample_claims(), name),
                    set_member(sample_claims(), name, Value::Null),
                ] {
                    assert!(matches!(
                        extract_error_kind(verify_claims(&claims).await),
                        Some(ErrorKind::Json(_)),
                    ));
                }
            }
        }

        #[tokio::test]
        async fn reject_non_integer_time() {
            for name in ["iat", "exp"] {
                for time in [
                    json!(1_767_225_600.0),
                    json!(1_767_225_600.5),
                    json!("1767225600"),
                    json!([1_767_225_600]),
                    json!(true),
                ] {
                    assert!(matches!(
                        extract_error_kind(
                            verify_claims(&set_member(sample_claims(), name, time)).await,
                        ),
                        Some(ErrorKind::Json(_)),
                    ));
                }
            }
        }

        #[tokio::test]
        async fn reject_time_in_exponent_notation() {
            assert!(matches!(
                extract_error_kind(verify(
                    &sign_claims(r#"{"iat":1.7672256e9,"exp":1767225900}"#).await,
                    signer().public_key(),
                )),
                Some(ErrorKind::Json(_)),
            ));
        }

        #[tokio::test]
        async fn reject_out_of_range_time() {
            for name in ["iat", "exp"] {
                for time in [
                    json!(Timestamp::MAX.as_second() + 1),
                    json!(Timestamp::MIN.as_second() - 1),
                    json!(i64::MAX),
                    json!(i64::MIN),
                    json!(u64::MAX),
                ] {
                    assert!(matches!(
                        extract_error_kind(
                            verify_claims(&set_member(sample_claims(), name, time)).await,
                        ),
                        Some(ErrorKind::Json(_)),
                    ));
                }
            }
        }
    }

    mod signature {
        use super::*;

        #[tokio::test]
        async fn reject_tampered_signature() {
            for signer in signers() {
                let [header, claims, signature] =
                    decode_token(&sign_token(&signer, issue_time()).await.unwrap());
                let (first, rest) = signature.split_first().unwrap();

                for signature in [
                    [&[first ^ 1], rest].concat(),
                    rest.into(),
                    [signature.as_slice(), &[0]].concat(),
                ] {
                    assert_eq!(
                        verify(
                            &encode_token(&[&header, &claims, &signature]),
                            signer.public_key(),
                        ),
                        Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_tampered_header() {
            for signer in signers() {
                let [header, claims, signature] =
                    decode_token(&sign_token(&signer, issue_time()).await.unwrap());

                assert_eq!(
                    verify(
                        &encode_token(&[
                            set_member(decode_json(&header), "foo", "bar")
                                .to_string()
                                .as_bytes(),
                            &claims,
                            &signature,
                        ]),
                        signer.public_key(),
                    ),
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                );
            }
        }

        #[tokio::test]
        async fn reject_tampered_claims() {
            for signer in signers() {
                let [header, claims, signature] =
                    decode_token(&sign_token(&signer, issue_time()).await.unwrap());

                for name in ["iat", "exp"] {
                    assert_eq!(
                        verify(
                            &encode_token(&[
                                &header,
                                set_member(
                                    decode_json(&claims),
                                    name,
                                    (issue_time() + seconds(1)).as_second(),
                                )
                                .to_string()
                                .as_bytes(),
                                &signature,
                            ]),
                            signer.public_key(),
                        ),
                        Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_signature_of_other_key() {
            for signer in signers() {
                assert_eq!(
                    verify(
                        &sign_token(&signer, issue_time()).await.unwrap(),
                        LocalSigner::from_pem(&generate_key(signer.public_key().algorithm()))
                            .unwrap()
                            .public_key(),
                    ),
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                );
            }
        }

        #[test]
        fn reject_signature_of_embedded_key() {
            let key_pair = Ed25519KeyPair::generate().unwrap();

            assert_eq!(
                verify(
                    &sign_header_with(
                        &set_member(
                            sample_header(signer().public_key()),
                            "jwk",
                            json!({
                                "kty": "OKP",
                                "crv": "Ed25519",
                                "x": URL_SAFE_NO_PAD.encode(key_pair.public_key()),
                            }),
                        ),
                        |input| key_pair.sign(input),
                    ),
                    signer().public_key(),
                ),
                Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
            );
        }

        #[test]
        fn reject_symmetric_signature() {
            for signer in signers() {
                assert_eq!(
                    verify(
                        &sign_header_with(
                            &set_member(sample_header(signer.public_key()), "alg", "HS256"),
                            |input| {
                                hmac::sign(
                                    &hmac::Key::new(hmac::HMAC_SHA256, signer.public_key().der()),
                                    input,
                                )
                            },
                        ),
                        signer.public_key(),
                    ),
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidAlgorithm.into())),
                );
            }
        }

        #[test]
        fn reject_signature_in_der() {
            let document = EcdsaKeyPair::generate_pkcs8(
                &ECDSA_P256_SHA256_FIXED_SIGNING,
                &SystemRandom::new(),
            )
            .unwrap();

            for (algorithm, result) in [
                (&ECDSA_P256_SHA256_FIXED_SIGNING, Ok(())),
                (
                    &ECDSA_P256_SHA256_ASN1_SIGNING,
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                ),
            ] {
                let key_pair = EcdsaKeyPair::from_pkcs8(algorithm, document.as_ref()).unwrap();
                let key =
                    PublicKey::from_der(key_pair.public_key().as_der().unwrap().as_ref().into())
                        .unwrap();

                assert_eq!(
                    verify(
                        &sign_header_with(&sample_header(&key), |input| {
                            key_pair.sign(&SystemRandom::new(), input).unwrap()
                        }),
                        &key,
                    ),
                    result,
                );
            }
        }

        #[tokio::test]
        async fn verify_signature_before_claims() {
            for signer in signers() {
                let header = sample_header(signer.public_key()).to_string();
                let [_, _, signature] =
                    decode_token(&sign_token(&signer, issue_time()).await.unwrap());

                for (claims, error) in [
                    (
                        set_member(sample_claims(), "aud", "foo"),
                        ClientTokenError::Jwt(ErrorKind::InvalidAudience.into()),
                    ),
                    (
                        set_member(sample_claims(), "exp", issue_time().as_second()),
                        ClientTokenError::InvalidLifetime,
                    ),
                    (json!({ "iat": 0, "exp": 300 }), ClientTokenError::Expired),
                    (
                        json!({
                            "iat": Timestamp::MAX.as_second() - 300,
                            "exp": Timestamp::MAX.as_second(),
                        }),
                        ClientTokenError::NotYetValid,
                    ),
                ] {
                    assert_eq!(
                        verify_parts(&signer, &header, &claims.to_string()).await,
                        Err(error),
                    );
                    assert_eq!(
                        verify(
                            &encode_token(&[
                                header.as_bytes(),
                                claims.to_string().as_bytes(),
                                &signature,
                            ]),
                            signer.public_key(),
                        ),
                        Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                    );
                }
            }
        }

        #[tokio::test]
        async fn verify_signature_before_malformed_claims() {
            for signer in signers() {
                let header = sample_header(signer.public_key()).to_string();
                let [_, _, signature] =
                    decode_token(&sign_token(&signer, issue_time()).await.unwrap());

                assert!(matches!(
                    extract_error_kind(verify_parts(&signer, &header, "{}").await),
                    Some(ErrorKind::Json(_)),
                ));
                assert_eq!(
                    verify(
                        &encode_token(&[header.as_bytes(), b"{}", &signature]),
                        signer.public_key(),
                    ),
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                );
            }
        }

        #[tokio::test]
        async fn verify_signature_before_type() {
            for signer in signers() {
                let header = set_member(sample_header(signer.public_key()), "typ", "JWT");
                let [_, claims, signature] =
                    decode_token(&sign_token(&signer, issue_time()).await.unwrap());

                assert_eq!(
                    verify_header(&signer, &header).await,
                    Err(ClientTokenError::InvalidType),
                );
                assert_eq!(
                    verify(
                        &encode_token(&[header.to_string().as_bytes(), &claims, &signature]),
                        signer.public_key(),
                    ),
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                );
            }
        }
    }

    mod header {
        use super::*;

        #[tokio::test]
        async fn accept_unknown_parameter() {
            for signer in signers() {
                for (name, value) in [
                    ("jku", json!("https://example.com/keys")),
                    ("jwk", json!({ "kty": "OKP", "crv": "Ed25519", "x": "foo" })),
                    ("x5u", json!("https://example.com/certificate")),
                    ("x5c", json!(["foo"])),
                    ("foo", json!({ "bar": [42] })),
                ] {
                    assert_eq!(
                        verify_header(
                            &signer,
                            &set_member(sample_header(signer.public_key()), name, value),
                        )
                        .await,
                        Ok(()),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_invalid_type() {
            for signer in signers() {
                for r#type in [
                    "",
                    "JWT",
                    "jwt",
                    "piccat-client",
                    "PICCAT-CLIENT+JWT",
                    "application/piccat-client+jwt",
                    "piccat-client+jwt ",
                ] {
                    assert_eq!(
                        verify_header(
                            &signer,
                            &set_member(sample_header(signer.public_key()), "typ", r#type),
                        )
                        .await,
                        Err(ClientTokenError::InvalidType),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_missing_type() {
            for signer in signers() {
                for header in [
                    remove_member(sample_header(signer.public_key()), "typ"),
                    set_member(sample_header(signer.public_key()), "typ", Value::Null),
                ] {
                    assert_eq!(
                        verify_header(&signer, &header).await,
                        Err(ClientTokenError::InvalidType),
                    );
                }
            }
        }

        #[tokio::test]
        async fn verify_type_before_times() {
            for signer in signers() {
                for claims in [
                    set_member(sample_claims(), "exp", issue_time().as_second()),
                    json!({ "iat": 0, "exp": 300 }),
                    json!({
                        "iat": Timestamp::MAX.as_second() - 300,
                        "exp": Timestamp::MAX.as_second(),
                    }),
                ] {
                    assert_eq!(
                        verify_parts(
                            &signer,
                            &set_member(sample_header(signer.public_key()), "typ", "JWT")
                                .to_string(),
                            &claims.to_string(),
                        )
                        .await,
                        Err(ClientTokenError::InvalidType),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_critical_parameter() {
            for signer in signers() {
                for name in ["foo", "exp"] {
                    assert_eq!(
                        verify_header(
                            &signer,
                            &set_member(sample_header(signer.public_key()), "crit", json!([name])),
                        )
                        .await,
                        Err(ClientTokenError::Jwt(ErrorKind::InvalidToken.into())),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_invalid_algorithm() {
            for signer in signers() {
                let header = sample_header(signer.public_key());

                for algorithm in ["ES256", "ES384", "EdDSA", "HS256", "RS256"]
                    .into_iter()
                    .filter(|algorithm| header["alg"] != *algorithm)
                {
                    assert_eq!(
                        verify_header(&signer, &set_member(header.clone(), "alg", algorithm)).await,
                        Err(ClientTokenError::Jwt(ErrorKind::InvalidAlgorithm.into())),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_unknown_algorithm() {
            for signer in signers() {
                assert!(matches!(
                    extract_error_kind(
                        verify_header(
                            &signer,
                            &set_member(sample_header(signer.public_key()), "alg", "none"),
                        )
                        .await,
                    ),
                    Some(ErrorKind::Json(_)),
                ));
            }
        }

        #[tokio::test]
        async fn reject_missing_algorithm() {
            for signer in signers() {
                for header in [
                    remove_member(sample_header(signer.public_key()), "alg"),
                    set_member(sample_header(signer.public_key()), "alg", Value::Null),
                ] {
                    assert!(matches!(
                        extract_error_kind(verify_header(&signer, &header).await),
                        Some(ErrorKind::Json(_)),
                    ));
                }
            }
        }
    }

    mod client_id {
        use super::*;

        #[tokio::test]
        async fn decode_signed_client_id() {
            for signer in signers() {
                assert_eq!(
                    decode_client_id(&sign_token(&signer, issue_time()).await.unwrap()),
                    Ok(signer.public_key().into()),
                );
            }
        }

        #[tokio::test]
        async fn reject_missing_client_id() {
            for signer in signers() {
                for header in [
                    remove_member(sample_header(signer.public_key()), "kid"),
                    set_member(sample_header(signer.public_key()), "kid", Value::Null),
                ] {
                    assert_eq!(
                        decode_client_id(&sign_header(&signer, &header).await),
                        Err(ClientTokenError::MissingClientId),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_invalid_client_id() {
            for signer in signers() {
                let header = sample_header(signer.public_key());
                let id = header["kid"].as_str().unwrap();

                for id in [
                    "",
                    "foo",
                    id.strip_prefix("ni:///sha-256;").unwrap(),
                    &format!(" {id}"),
                    &format!("{id} "),
                ] {
                    assert_eq!(
                        decode_client_id(
                            &sign_header(&signer, &set_member(header.clone(), "kid", id)).await,
                        ),
                        Err(ClientIdError::Parse(id.into()).into()),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_non_string_client_id() {
            for signer in signers() {
                let header = sample_header(signer.public_key());

                for id in [json!(42), json!([header["kid"]])] {
                    assert!(matches!(
                        extract_error_kind(decode_client_id(
                            &sign_header(&signer, &set_member(header.clone(), "kid", id)).await,
                        )),
                        Some(ErrorKind::Json(_)),
                    ));
                }
            }
        }
    }

    mod format {
        use super::*;

        #[tokio::test]
        async fn reject_too_few_parts() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for token in [
                "".into(),
                "foo".into(),
                header.into(),
                format!("{header}.{claims}"),
                format!("{header}.{signature}"),
            ] {
                assert_eq!(
                    verify(&token, signer().public_key()),
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidToken.into())),
                );
            }
        }

        #[tokio::test]
        async fn reject_too_many_parts() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for token in [
                format!("{token}."),
                format!(".{token}"),
                format!("{token}.{signature}"),
                format!("{header}.{claims}.{claims}.{signature}"),
            ] {
                assert!(matches!(
                    extract_error_kind(verify(&token, signer().public_key())),
                    Some(ErrorKind::Base64(_)),
                ));
            }
        }

        #[tokio::test]
        async fn reject_empty_part() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for token in [
                "..".into(),
                format!(".{claims}.{signature}"),
                sign(&signer(), &format!("{header}.")).await,
            ] {
                assert!(matches!(
                    extract_error_kind(verify(&token, signer().public_key())),
                    Some(ErrorKind::Json(_)),
                ));
            }

            assert_eq!(
                verify(&format!("{header}.{claims}."), signer().public_key()),
                Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
            );
        }

        #[tokio::test]
        async fn reject_part_outside_alphabet() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for suffix in ["=", "+", "/", "!", " ", "\n"] {
                for token in [
                    format!("{header}{suffix}.{claims}.{signature}"),
                    sign(&signer(), &format!("{header}.{claims}{suffix}")).await,
                    format!("{header}.{claims}.{signature}{suffix}"),
                ] {
                    assert!(matches!(
                        extract_error_kind(verify(&token, signer().public_key())),
                        Some(ErrorKind::Base64(_)),
                    ));
                }
            }

            assert!(matches!(
                extract_error_kind(verify(&format!(" {token}"), signer().public_key())),
                Some(ErrorKind::Base64(_)),
            ));
        }

        #[tokio::test]
        async fn reject_non_json_part() {
            for signer in signers() {
                let header = sample_header(signer.public_key()).to_string();
                let claims = sample_claims().to_string();

                for (header, claims) in [
                    ("{".into(), claims.clone()),
                    (format!("{header}{header}"), claims.clone()),
                    (header.clone(), "{".into()),
                    (header, format!("{claims}{claims}")),
                ] {
                    assert!(matches!(
                        extract_error_kind(verify_parts(&signer, &header, &claims).await),
                        Some(ErrorKind::Json(_)),
                    ));
                }
            }
        }
    }
}
