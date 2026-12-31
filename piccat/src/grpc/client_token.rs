//! A client token.

mod error;
mod serialized;

pub use self::error::ClientTokenError;
use self::serialized::SerializedClaims;
use crate::ClientId;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jiff::{SignedDuration, Timestamp};
use jsonwebtoken::{
    Algorithm, DecodingKey, Header, Validation, decode, decode_header,
    jwk::{
        AlgorithmParameters, CommonParameters, EllipticCurve, Jwk, OctetKeyPairParameters,
        OctetKeyPairType,
    },
};
use piccat_core::{KeyAlgorithm, PublicKey, PublicKeyError, Signer, SignerError};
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
    sign_input(
        signer,
        &[
            json!(Header {
                typ: Some(TOKEN_TYPE.into()),
                jwk: Some(Jwk {
                    common: CommonParameters::default(),
                    algorithm: AlgorithmParameters::OctetKeyPair(OctetKeyPairParameters {
                        key_type: OctetKeyPairType::OctetKeyPair,
                        curve: EllipticCurve::Ed25519,
                        x: URL_SAFE_NO_PAD.encode(signer.public_key().bytes()),
                    }),
                }),
                ..Header::new(Algorithm::EdDSA)
            }),
            json!(SerializedClaims {
                iat: now,
                exp: now + LIFETIME,
                nbf: None,
            }),
        ]
        .map(|part| URL_SAFE_NO_PAD.encode(part.to_string()))
        .join("."),
    )
    .await
}

/// Verifies a token.
pub fn verify_token(token: &str, now: Timestamp) -> Result<ClientId, ClientTokenError> {
    let header = decode_header(token)?;

    if header.typ.as_deref() != Some(TOKEN_TYPE) {
        return Err(ClientTokenError::InvalidType);
    }

    let Some(
        key @ Jwk {
            algorithm:
                AlgorithmParameters::OctetKeyPair(OctetKeyPairParameters {
                    curve: EllipticCurve::Ed25519,
                    ..
                }),
            ..
        },
    ) = &header.jwk
    else {
        return Err(PublicKeyError::UnsupportedKey.into());
    };
    let key = DecodingKey::from_jwk(key)?;
    let public_key = PublicKey::new(KeyAlgorithm::Ed25519, key.try_get_as_bytes()?)?;
    let claims = decode::<SerializedClaims>(
        token,
        &key,
        // The clock given decides times instead of the system clock.
        &Validation {
            validate_exp: false,
            ..Validation::new(Algorithm::EdDSA)
        },
    )?
    .claims;

    if claims.exp <= claims.iat || claims.exp.duration_since(claims.iat) > LIFETIME {
        Err(ClientTokenError::InvalidLifetime)
    } else if claims
        .iat
        .max(claims.nbf.unwrap_or(claims.iat))
        .duration_since(now)
        > MAX_CLOCK_DIFFERENCE
    {
        Err(ClientTokenError::NotYetValid)
    } else if now.duration_since(claims.exp) >= MAX_CLOCK_DIFFERENCE {
        Err(ClientTokenError::Expired)
    } else {
        Ok((&public_key).into())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{create_token, issue_time};
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
    use piccat_core::{LocalSigner, test::ED25519_KEY};
    use serde_json::{Value, from_slice};

    const UNSUPPORTED_KEY: ClientTokenError =
        ClientTokenError::PublicKey(PublicKeyError::UnsupportedKey);

    fn seconds(seconds: i64) -> SignedDuration {
        SignedDuration::from_secs(seconds)
    }

    fn signer() -> LocalSigner {
        LocalSigner::from_pem(&ED25519_KEY).unwrap()
    }

    fn sample_key() -> Value {
        json!({
            "kty": "OKP",
            "crv": "Ed25519",
            "x": URL_SAFE_NO_PAD.encode(signer().public_key().bytes()),
        })
    }

    fn sample_header() -> Value {
        json!({ "alg": "EdDSA", "typ": "piccat-client+jwt", "jwk": sample_key() })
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

    fn duplicate_member(object: &Value, name: &str) -> String {
        format!(
            "{{{}:{},{}",
            json!(name),
            object[name],
            &object.to_string()[1..]
        )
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

    // Another byte fills the unused bits of the last character.
    fn encode_non_canonical(bytes: &[u8]) -> String {
        URL_SAFE_NO_PAD.encode([bytes, &[u8::MAX]].concat())[..URL_SAFE_NO_PAD.encode(bytes).len()]
            .into()
    }

    fn decode_json(json: &[u8]) -> Value {
        from_slice(json).unwrap()
    }

    async fn sign(input: &str) -> String {
        sign_input(&signer(), input).await.unwrap()
    }

    async fn sign_parts(header: &str, claims: &str) -> String {
        sign(&encode_token(&[header.as_bytes(), claims.as_bytes()])).await
    }

    fn verify(token: &str) -> Result<ClientId, ClientTokenError> {
        verify_token(token, issue_time())
    }

    async fn verify_parts(header: &str, claims: &str) -> Result<ClientId, ClientTokenError> {
        verify(&sign_parts(header, claims).await)
    }

    async fn verify_header(header: &Value) -> Result<ClientId, ClientTokenError> {
        verify_parts(&header.to_string(), &sample_claims().to_string()).await
    }

    async fn verify_key(key: &Value) -> Result<ClientId, ClientTokenError> {
        verify_header(&set_member(sample_header(), "jwk", key.clone())).await
    }

    async fn verify_claims(claims: &Value) -> Result<ClientId, ClientTokenError> {
        verify_parts(&sample_header().to_string(), &claims.to_string()).await
    }

    #[tokio::test]
    async fn verify_signed_token() {
        assert_eq!(
            verify(&create_token(&ED25519_KEY, issue_time()).await),
            Ok(signer().public_key().into()),
        );
    }

    #[tokio::test]
    async fn verify_sample_token() {
        assert_eq!(
            verify_header(&sample_header()).await,
            Ok(signer().public_key().into()),
        );
    }

    #[tokio::test]
    async fn sign_header_and_claims() {
        let [parts @ .., signature] = decode_token(&create_token(&ED25519_KEY, issue_time()).await);

        assert_eq!(
            parts.map(|part| decode_json(&part)),
            [sample_header(), sample_claims()],
        );
        assert_eq!(signature.len(), 64);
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
                assert!(verify_token(&token, time).is_ok());
            }
        }

        #[tokio::test]
        async fn accept_token_after_system_time() {
            let time = Timestamp::MAX - LIFETIME;

            assert!(
                verify_token(
                    &sign_parts(
                        &sample_header().to_string(),
                        &json!({
                            "iat": time.as_second(),
                            "nbf": time.as_second(),
                            "exp": (time + LIFETIME).as_second(),
                        })
                        .to_string(),
                    )
                    .await,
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
                    verify_token(&token, time),
                    Err(ClientTokenError::NotYetValid),
                );
            }
        }

        #[tokio::test]
        async fn reject_expired_token() {
            let token = create_token(&ED25519_KEY, issue_time()).await;

            for time in [issue_time() + LIFETIME + seconds(30), Timestamp::MAX] {
                assert_eq!(verify_token(&token, time), Err(ClientTokenError::Expired));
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
        async fn accept_not_before_time_within_clock_difference() {
            for time in [
                Timestamp::MIN,
                issue_time() - seconds(1),
                issue_time(),
                issue_time() + seconds(30),
            ] {
                assert!(
                    verify_claims(&set_member(sample_claims(), "nbf", time.as_second()))
                        .await
                        .is_ok()
                );
            }
        }

        #[tokio::test]
        async fn accept_null_not_before_time() {
            assert!(
                verify_claims(&set_member(sample_claims(), "nbf", Value::Null))
                    .await
                    .is_ok()
            );
        }

        #[tokio::test]
        async fn reject_not_before_time_beyond_clock_difference() {
            for time in [
                issue_time() + seconds(31),
                issue_time() + LIFETIME,
                Timestamp::MAX,
            ] {
                assert_eq!(
                    verify_claims(&set_member(sample_claims(), "nbf", time.as_second())).await,
                    Err(ClientTokenError::NotYetValid),
                );
            }
        }

        #[tokio::test]
        async fn reject_token_not_yet_valid_after_not_before_time() {
            assert_eq!(
                verify_token(
                    &sign_parts(
                        &sample_header().to_string(),
                        &set_member(sample_claims(), "nbf", 0).to_string(),
                    )
                    .await,
                    issue_time() - seconds(31),
                ),
                Err(ClientTokenError::NotYetValid),
            );
        }

        #[tokio::test]
        async fn accept_unknown_claim() {
            for (name, value) in [
                ("iss", json!("foo")),
                ("sub", json!("foo")),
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
            for (audience, error) in [
                (json!("foo"), ClientTokenError::InvalidAudience),
                (json!(["foo"]), ClientTokenError::InvalidAudience),
                (json!(["foo", "bar"]), ClientTokenError::InvalidAudience),
                (json!([]), ClientTokenError::InvalidAudience),
                (json!(42), ClientTokenError::Malformed),
            ] {
                assert_eq!(
                    verify_claims(&set_member(sample_claims(), "aud", audience)).await,
                    Err(error),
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
                    assert_eq!(
                        verify_claims(&claims).await,
                        Err(ClientTokenError::Malformed),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_non_integer_time() {
            for name in ["iat", "exp", "nbf"] {
                for time in [
                    json!(1_767_225_600.0),
                    json!(1_767_225_600.5),
                    json!("1767225600"),
                    json!([1_767_225_600]),
                    json!(true),
                ] {
                    assert_eq!(
                        verify_claims(&set_member(sample_claims(), name, time)).await,
                        Err(ClientTokenError::Malformed),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_time_in_exponent_notation() {
            assert_eq!(
                verify_parts(
                    &sample_header().to_string(),
                    r#"{"iat":1.7672256e9,"exp":1767225900}"#,
                )
                .await,
                Err(ClientTokenError::Malformed),
            );
        }

        #[tokio::test]
        async fn reject_out_of_range_time() {
            for name in ["iat", "exp", "nbf"] {
                for time in [
                    json!(Timestamp::MAX.as_second() + 1),
                    json!(Timestamp::MIN.as_second() - 1),
                    json!(i64::MAX),
                    json!(i64::MIN),
                    json!(u64::MAX),
                ] {
                    assert_eq!(
                        verify_claims(&set_member(sample_claims(), name, time)).await,
                        Err(ClientTokenError::Malformed),
                    );
                }
            }
        }
    }

    mod signature {
        use super::*;

        #[tokio::test]
        async fn reject_tampered_signature() {
            let [header, claims, mut signature] =
                decode_token(&create_token(&ED25519_KEY, issue_time()).await);
            signature[0] ^= 1;

            assert_eq!(
                verify(&encode_token(&[&header, &claims, &signature])),
                Err(ClientTokenError::InvalidSignature),
            );
        }

        #[tokio::test]
        async fn reject_tampered_header() {
            let [header, claims, signature] =
                decode_token(&create_token(&ED25519_KEY, issue_time()).await);

            assert_eq!(
                verify(&encode_token(&[
                    set_member(decode_json(&header), "foo", "bar")
                        .to_string()
                        .as_bytes(),
                    &claims,
                    &signature,
                ])),
                Err(ClientTokenError::InvalidSignature),
            );
        }

        #[tokio::test]
        async fn reject_tampered_claims() {
            let [header, claims, signature] =
                decode_token(&create_token(&ED25519_KEY, issue_time()).await);

            for name in ["iat", "exp"] {
                assert_eq!(
                    verify(&encode_token(&[
                        &header,
                        set_member(
                            decode_json(&claims),
                            name,
                            (issue_time() + seconds(1)).as_second(),
                        )
                        .to_string()
                        .as_bytes(),
                        &signature,
                    ])),
                    Err(ClientTokenError::InvalidSignature),
                );
            }
        }

        #[tokio::test]
        async fn reject_signature_of_other_key() {
            assert_eq!(
                verify_key(&set_member(
                    sample_key(),
                    "x",
                    URL_SAFE_NO_PAD.encode(Ed25519KeyPair::generate().unwrap().public_key()),
                ))
                .await,
                Err(ClientTokenError::InvalidSignature),
            );
        }

        #[tokio::test]
        async fn verify_signature_before_claims() {
            let [header, _, signature] =
                decode_token(&create_token(&ED25519_KEY, issue_time()).await);

            for (claims, error) in [
                (json!({}), ClientTokenError::Malformed),
                (
                    set_member(sample_claims(), "aud", "foo"),
                    ClientTokenError::InvalidAudience,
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
                assert_eq!(verify_claims(&claims).await, Err(error));
                assert_eq!(
                    verify(&encode_token(&[
                        &header,
                        claims.to_string().as_bytes(),
                        &signature,
                    ])),
                    Err(ClientTokenError::InvalidSignature),
                );
            }
        }
    }

    mod header {
        use super::*;

        #[tokio::test]
        async fn accept_unknown_parameter() {
            for (name, value) in [
                ("kid", json!("foo")),
                ("jku", json!("https://example.com/keys")),
                ("x5u", json!("https://example.com/certificate")),
                ("x5c", json!(["foo"])),
                ("foo", json!({ "bar": [42] })),
            ] {
                assert_eq!(
                    verify_header(&set_member(sample_header(), name, value)).await,
                    Ok(signer().public_key().into()),
                );
            }
        }

        #[tokio::test]
        async fn reject_invalid_type() {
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
                    verify_header(&set_member(sample_header(), "typ", r#type)).await,
                    Err(ClientTokenError::InvalidType),
                );
            }
        }

        #[tokio::test]
        async fn reject_missing_type() {
            for header in [
                remove_member(sample_header(), "typ"),
                set_member(sample_header(), "typ", Value::Null),
            ] {
                assert_eq!(
                    verify_header(&header).await,
                    Err(ClientTokenError::InvalidType),
                );
            }
        }

        #[tokio::test]
        async fn reject_critical_parameter() {
            for parameters in [
                json!(["foo"]),
                json!(["exp"]),
                json!(["b64"]),
                json!([]),
                json!("foo"),
            ] {
                assert_eq!(
                    verify_header(&set_member(sample_header(), "crit", parameters)).await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }

        #[tokio::test]
        async fn reject_invalid_algorithm() {
            for (algorithm, error) in [
                ("ES256", ClientTokenError::InvalidAlgorithm),
                ("HS256", ClientTokenError::InvalidAlgorithm),
                ("RS256", ClientTokenError::InvalidAlgorithm),
                ("", ClientTokenError::Malformed),
                ("none", ClientTokenError::Malformed),
                ("eddsa", ClientTokenError::Malformed),
                ("Ed25519", ClientTokenError::Malformed),
            ] {
                assert_eq!(
                    verify_header(&set_member(sample_header(), "alg", algorithm)).await,
                    Err(error),
                );
            }
        }

        #[tokio::test]
        async fn reject_missing_algorithm() {
            for header in [
                remove_member(sample_header(), "alg"),
                set_member(sample_header(), "alg", Value::Null),
            ] {
                assert_eq!(
                    verify_header(&header).await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }
    }

    mod key {
        use super::*;

        #[tokio::test]
        async fn accept_unknown_key_member() {
            for (name, value) in [
                ("use", json!("sig")),
                ("alg", json!("EdDSA")),
                ("foo", json!({ "bar": [42] })),
            ] {
                assert_eq!(
                    verify_key(&set_member(sample_key(), name, value)).await,
                    Ok(signer().public_key().into()),
                );
            }
        }

        #[tokio::test]
        async fn reject_missing_key() {
            for header in [
                remove_member(sample_header(), "jwk"),
                set_member(sample_header(), "jwk", Value::Null),
            ] {
                assert_eq!(verify_header(&header).await, Err(UNSUPPORTED_KEY));
            }
        }

        #[tokio::test]
        async fn reject_incomplete_key() {
            for name in ["kty", "crv", "x"] {
                assert_eq!(
                    verify_key(&remove_member(sample_key(), name)).await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_unsupported_key_type() {
            let bytes = &sample_key()["x"];

            for key in [
                set_member(sample_key(), "kty", "okp"),
                json!({ "kty": "EC", "crv": "P-256", "x": bytes, "y": bytes }),
                json!({ "kty": "RSA", "n": bytes, "e": bytes }),
                json!({ "kty": "oct", "k": bytes }),
            ] {
                assert_eq!(verify_key(&key).await, Err(UNSUPPORTED_KEY));
            }
        }

        #[tokio::test]
        async fn reject_unsupported_curve() {
            for curve in ["", "Ed448", "X25519", "P-256", "ed25519"] {
                assert_eq!(
                    verify_key(&set_member(sample_key(), "crv", curve)).await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_invalid_key_length() {
            let signer = signer();
            let key = signer.public_key();

            for bytes in [
                &[],
                &key.bytes()[1..],
                &[key.bytes(), &[0]].concat(),
                key.der(),
            ] {
                assert_eq!(
                    verify_key(&set_member(
                        sample_key(),
                        "x",
                        URL_SAFE_NO_PAD.encode(bytes),
                    ))
                    .await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_malformed_key() {
            let bytes = URL_SAFE_NO_PAD.encode(signer().public_key().bytes());

            for key in [
                json!("foo"),
                set_member(sample_key(), "x", format!("{bytes}=")),
                set_member(sample_key(), "x", format!("{bytes} ")),
                set_member(sample_key(), "x", format!("+{}", &bytes[1..])),
                set_member(
                    sample_key(),
                    "x",
                    encode_non_canonical(signer().public_key().bytes()),
                ),
            ] {
                assert_eq!(verify_key(&key).await, Err(ClientTokenError::Malformed));
            }
        }
    }

    mod format {
        use super::*;

        #[tokio::test]
        async fn reject_invalid_part_count() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for token in [
                "".into(),
                "foo".into(),
                header.into(),
                format!("{header}.{claims}"),
                format!("{header}.{signature}"),
                format!("{token}."),
                format!(".{token}"),
                format!("{token}.{signature}"),
                format!("{header}.{claims}.{claims}.{signature}"),
            ] {
                assert_eq!(verify(&token), Err(ClientTokenError::Malformed));
            }
        }

        #[tokio::test]
        async fn reject_empty_part() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for (token, error) in [
                ("..".into(), ClientTokenError::Malformed),
                (
                    format!(".{claims}.{signature}"),
                    ClientTokenError::Malformed,
                ),
                (
                    sign(&format!("{header}.")).await,
                    ClientTokenError::Malformed,
                ),
                (
                    format!("{header}.{claims}."),
                    ClientTokenError::InvalidSignature,
                ),
            ] {
                assert_eq!(verify(&token), Err(error));
            }
        }

        #[tokio::test]
        async fn reject_part_outside_alphabet() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for suffix in ["=", "+", "/", "!", " ", "\n"] {
                for token in [
                    format!("{header}{suffix}.{claims}.{signature}"),
                    sign(&format!("{header}.{claims}{suffix}")).await,
                    format!("{header}.{claims}.{signature}{suffix}"),
                ] {
                    assert_eq!(verify(&token), Err(ClientTokenError::Malformed));
                }
            }

            assert_eq!(
                verify(&format!(" {token}")),
                Err(ClientTokenError::Malformed),
            );
        }

        #[tokio::test]
        async fn reject_non_canonical_part() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for token in [
                // A space gives the header unused bits.
                sign(&format!(
                    "{}.{claims}",
                    encode_non_canonical(format!("{} ", sample_header()).as_bytes())
                ))
                .await,
                sign(&format!(
                    "{header}.{}",
                    encode_non_canonical(sample_claims().to_string().as_bytes())
                ))
                .await,
                format!(
                    "{header}.{claims}.{}",
                    encode_non_canonical(&URL_SAFE_NO_PAD.decode(signature).unwrap())
                ),
            ] {
                assert_eq!(verify(&token), Err(ClientTokenError::Malformed));
            }
        }

        #[tokio::test]
        async fn reject_non_json_part() {
            let header = sample_header().to_string();
            let claims = sample_claims().to_string();

            for (header, claims) in [
                ("{".into(), claims.clone()),
                (format!("{header}{header}"), claims.clone()),
                (header.clone(), "{".into()),
                (header, format!("{claims}{claims}")),
            ] {
                assert_eq!(
                    verify_parts(&header, &claims).await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }

        #[tokio::test]
        async fn reject_non_object_part() {
            let header = sample_header();
            let claims = sample_claims();

            for (header, claims) in [
                (
                    json!([header["alg"], header["typ"], header["jwk"]]),
                    claims.clone(),
                ),
                (header, json!([claims["iat"], claims["exp"]])),
            ] {
                assert_eq!(
                    verify_parts(&header.to_string(), &claims.to_string()).await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }

        #[tokio::test]
        async fn reject_duplicate_parameter() {
            for name in ["alg", "typ", "jwk"] {
                assert_eq!(
                    verify_parts(
                        &duplicate_member(&sample_header(), name),
                        &sample_claims().to_string(),
                    )
                    .await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }

        #[tokio::test]
        async fn reject_duplicate_key_member() {
            for name in ["kty", "crv", "x"] {
                assert_eq!(
                    verify_parts(
                        &format!(
                            r#"{{"alg":"EdDSA","typ":"piccat-client+jwt","jwk":{}}}"#,
                            duplicate_member(&sample_key(), name)
                        ),
                        &sample_claims().to_string(),
                    )
                    .await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_duplicate_claim() {
            for name in ["iat", "exp", "nbf", "aud"] {
                assert_eq!(
                    verify_parts(
                        &sample_header().to_string(),
                        &duplicate_member(
                            &set_member(set_member(sample_claims(), "nbf", 0), "aud", "foo"),
                            name,
                        ),
                    )
                    .await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }
    }
}
