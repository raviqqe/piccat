//! A client token.

mod error;
mod serialized;
mod unique_object;

pub use self::error::ClientTokenError;
use self::{
    serialized::{SerializedClaims, SerializedHeader, SerializedPublicKey},
    unique_object::UniqueObject,
};
use crate::ClientId;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jiff::{SignedDuration, Timestamp};
use piccat_core::{KeyAlgorithm, PublicKey, PublicKeyError, Signer, SignerError};
use serde::de::DeserializeOwned;
use serde_json::{from_slice, json};

/// A prefix of a token in authorization metadata.
pub const TOKEN_PREFIX: &str = "Bearer ";

const TOKEN_TYPE: &str = "piccat-client+jwt";
const ED25519: &str = "Ed25519";
const ML_DSA_65: &str = "ML-DSA-65";
const LIFETIME: SignedDuration = SignedDuration::from_mins(5);
const MAX_CLOCK_DIFFERENCE: SignedDuration = SignedDuration::from_secs(30);

/// Signs a token.
pub async fn sign_token(
    signer: &(dyn Signer + Send + Sync),
    now: Timestamp,
) -> Result<String, SignerError> {
    let key = signer.public_key();
    let bytes = URL_SAFE_NO_PAD.encode(key.bytes());

    sign_input(
        signer,
        &[
            json!({
                "alg": algorithm_name(key.algorithm()),
                "typ": TOKEN_TYPE,
                "jwk": match key.algorithm() {
                    KeyAlgorithm::Ed25519 => json!({ "kty": "OKP", "crv": ED25519, "x": bytes }),
                    KeyAlgorithm::MlDsa65 => {
                        json!({ "kty": "AKP", "alg": ML_DSA_65, "pub": bytes })
                    }
                },
            }),
            json!({ "iat": now.as_second(), "exp": (now + LIFETIME).as_second() }),
        ]
        .map(|part| URL_SAFE_NO_PAD.encode(part.to_string()))
        .join("."),
    )
    .await
}

/// Verifies a token.
pub fn verify_token(token: &str, now: Timestamp) -> Result<ClientId, ClientTokenError> {
    let (input, signature) = token.rsplit_once('.').ok_or(ClientTokenError::Malformed)?;
    let [header, claims] = input.split('.').collect::<Vec<_>>()[..] else {
        return Err(ClientTokenError::Malformed);
    };
    let header = decode_object::<SerializedHeader>(header)?;

    if header.typ.as_deref() != Some(TOKEN_TYPE) {
        return Err(ClientTokenError::InvalidType);
    } else if header.crit.is_some() {
        return Err(ClientTokenError::UnsupportedExtension);
    }

    let key = PublicKey::try_from(header.jwk.into_value())?;

    if header.alg != algorithm_name(key.algorithm()) {
        return Err(ClientTokenError::InvalidAlgorithm);
    }

    key.verify(input.as_bytes(), &URL_SAFE_NO_PAD.decode(signature)?)?;

    let claims = decode_object::<SerializedClaims>(claims)?;

    if claims.aud.is_some() {
        Err(ClientTokenError::InvalidAudience)
    } else if claims.exp <= claims.iat || claims.exp.duration_since(claims.iat) > LIFETIME {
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
        Ok((&key).into())
    }
}

impl TryFrom<SerializedPublicKey> for PublicKey {
    type Error = ClientTokenError;

    fn try_from(key: SerializedPublicKey) -> Result<Self, Self::Error> {
        let (algorithm, bytes) = match key {
            SerializedPublicKey::Akp { alg, r#pub } if alg == ML_DSA_65 => {
                (KeyAlgorithm::MlDsa65, r#pub)
            }
            SerializedPublicKey::Okp { crv, x } if crv == ED25519 => (KeyAlgorithm::Ed25519, x),
            _ => return Err(PublicKeyError::UnsupportedKey.into()),
        };

        Ok(Self::new(algorithm, &URL_SAFE_NO_PAD.decode(bytes)?)?)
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

const fn algorithm_name(algorithm: KeyAlgorithm) -> &'static str {
    match algorithm {
        KeyAlgorithm::Ed25519 => ED25519,
        KeyAlgorithm::MlDsa65 => ML_DSA_65,
    }
}

fn decode_object<T: DeserializeOwned>(part: &str) -> Result<T, ClientTokenError> {
    Ok(from_slice::<UniqueObject<_>>(&URL_SAFE_NO_PAD.decode(part)?)?.into_value())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{create_token, issue_time};
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
    use base64::engine::general_purpose::URL_SAFE;
    use piccat_core::{
        LocalSigner,
        test::{ED25519_KEY, ML_DSA_65_KEY},
    };
    use serde_json::Value;

    const INVALID_SIGNATURE: ClientTokenError =
        ClientTokenError::PublicKey(PublicKeyError::InvalidSignature);
    // AWS KMS signs raw messages of up to 4,096 bytes.
    const MAX_MESSAGE_LENGTH: usize = 4096;

    fn seconds(seconds: i64) -> SignedDuration {
        SignedDuration::from_secs(seconds)
    }

    fn signer() -> LocalSigner {
        LocalSigner::from_pem(&ED25519_KEY).unwrap()
    }

    fn ml_dsa_65_signer() -> LocalSigner {
        LocalSigner::from_pem(&ML_DSA_65_KEY).unwrap()
    }

    fn sample_key() -> Value {
        json!({
            "kty": "OKP",
            "crv": "Ed25519",
            "x": URL_SAFE_NO_PAD.encode(signer().public_key().bytes()),
        })
    }

    fn sample_header() -> Value {
        json!({ "alg": "Ed25519", "typ": "piccat-client+jwt", "jwk": sample_key() })
    }

    fn sample_ml_dsa_65_key() -> Value {
        json!({
            "kty": "AKP",
            "alg": "ML-DSA-65",
            "pub": URL_SAFE_NO_PAD.encode(ml_dsa_65_signer().public_key().bytes()),
        })
    }

    fn sample_ml_dsa_65_header() -> Value {
        json!({ "alg": "ML-DSA-65", "typ": "piccat-client+jwt", "jwk": sample_ml_dsa_65_key() })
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
        for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
            let signer = LocalSigner::from_pem(pem).unwrap();

            assert_eq!(
                verify(&sign_token(&signer, issue_time()).await.unwrap()),
                Ok(signer.public_key().into()),
            );
        }
    }

    #[tokio::test]
    async fn verify_sample_token() {
        assert_eq!(
            verify_header(&sample_header()).await,
            Ok(signer().public_key().into()),
        );
    }

    #[tokio::test]
    async fn sign_token_with_every_key_algorithm() {
        for (key, header, length) in [
            (&ED25519_KEY, sample_header(), 64),
            (&ML_DSA_65_KEY, sample_ml_dsa_65_header(), 3309),
        ] {
            let [parts @ .., signature] = decode_token(&create_token(key, issue_time()).await);

            assert_eq!(
                parts.map(|part| decode_json(&part)),
                [header, sample_claims()],
            );
            assert_eq!(signature.len(), length);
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

    #[tokio::test]
    async fn sign_input_within_length_limit() {
        for key in [&ED25519_KEY, &ML_DSA_65_KEY] {
            assert!(
                create_token(key, issue_time())
                    .await
                    .rsplit_once('.')
                    .unwrap()
                    .0
                    .len()
                    <= MAX_MESSAGE_LENGTH
            );
        }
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
            for audience in [
                json!("foo"),
                json!(["foo"]),
                json!(["foo", "bar"]),
                json!([]),
                json!(null),
            ] {
                assert_eq!(
                    verify_claims(&set_member(sample_claims(), "aud", audience)).await,
                    Err(ClientTokenError::InvalidAudience),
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
            for key in [&ED25519_KEY, &ML_DSA_65_KEY] {
                let [header, claims, mut signature] =
                    decode_token(&create_token(key, issue_time()).await);
                signature[0] ^= 1;

                assert_eq!(
                    verify(&encode_token(&[&header, &claims, &signature])),
                    Err(INVALID_SIGNATURE),
                );
            }
        }

        #[tokio::test]
        async fn reject_tampered_header() {
            for key in [&ED25519_KEY, &ML_DSA_65_KEY] {
                let [header, claims, signature] =
                    decode_token(&create_token(key, issue_time()).await);

                assert_eq!(
                    verify(&encode_token(&[
                        set_member(decode_json(&header), "foo", "bar")
                            .to_string()
                            .as_bytes(),
                        &claims,
                        &signature,
                    ])),
                    Err(INVALID_SIGNATURE),
                );
            }
        }

        #[tokio::test]
        async fn reject_tampered_claims() {
            for key in [&ED25519_KEY, &ML_DSA_65_KEY] {
                let [header, claims, signature] =
                    decode_token(&create_token(key, issue_time()).await);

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
                        Err(INVALID_SIGNATURE),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_re_encoded_part() {
            let [header, claims, signature] =
                decode_token(&create_token(&ED25519_KEY, issue_time()).await);

            // Trailing spaces leave the objects unchanged.
            for (header, claims) in [
                ([&header[..], b" "].concat(), claims.clone()),
                (header.clone(), [&claims[..], b" "].concat()),
            ] {
                assert_eq!(
                    verify(&encode_token(&[&header, &claims, &signature])),
                    Err(INVALID_SIGNATURE),
                );
            }
        }

        #[tokio::test]
        async fn reject_signature_of_other_key() {
            for header in [
                set_member(
                    sample_header(),
                    "jwk",
                    set_member(
                        sample_key(),
                        "x",
                        URL_SAFE_NO_PAD.encode(Ed25519KeyPair::generate().unwrap().public_key()),
                    ),
                ),
                sample_ml_dsa_65_header(),
            ] {
                assert_eq!(verify_header(&header).await, Err(INVALID_SIGNATURE));
            }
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
                    Err(INVALID_SIGNATURE),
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
                json!([]),
                json!("foo"),
                json!(null),
            ] {
                assert_eq!(
                    verify_header(&set_member(sample_header(), "crit", parameters)).await,
                    Err(ClientTokenError::UnsupportedExtension),
                );
            }
        }

        #[tokio::test]
        async fn reject_invalid_algorithm() {
            for algorithm in [
                "",
                "none",
                "EdDSA",
                "ed25519",
                "ML-DSA-65",
                "ES256",
                "HS256",
                "RS256",
            ] {
                assert_eq!(
                    verify_header(&set_member(sample_header(), "alg", algorithm)).await,
                    Err(ClientTokenError::InvalidAlgorithm),
                );
            }
        }

        #[tokio::test]
        async fn reject_invalid_algorithm_of_ml_dsa_65_key() {
            for algorithm in ["none", "Ed25519", "ML-DSA-44", "ML-DSA-87"] {
                assert_eq!(
                    verify_header(&set_member(sample_ml_dsa_65_header(), "alg", algorithm)).await,
                    Err(ClientTokenError::InvalidAlgorithm),
                );
            }
        }

        #[tokio::test]
        async fn reject_malformed_parameter() {
            for header in [
                remove_member(sample_header(), "alg"),
                remove_member(sample_header(), "jwk"),
                set_member(sample_header(), "alg", Value::Null),
                set_member(sample_header(), "alg", 42),
                set_member(sample_header(), "typ", 42),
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

        const UNSUPPORTED_KEY: ClientTokenError =
            ClientTokenError::PublicKey(PublicKeyError::UnsupportedKey);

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
        async fn reject_unsupported_key_type() {
            for (key, r#type) in [
                (sample_key(), ""),
                (sample_key(), "EC"),
                (sample_key(), "RSA"),
                (sample_key(), "oct"),
                (sample_key(), "okp"),
                (sample_ml_dsa_65_key(), "akp"),
            ] {
                assert_eq!(
                    verify_key(&set_member(key, "kty", r#type)).await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_unsupported_curve() {
            for curve in ["", "Ed448", "X25519", "P-256", "ed25519", "ML-DSA-65"] {
                assert_eq!(
                    verify_key(&set_member(sample_key(), "crv", curve)).await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_unsupported_key_algorithm() {
            for algorithm in ["", "Ed25519", "ML-DSA-44", "ML-DSA-87", "ml-dsa-65"] {
                assert_eq!(
                    verify_key(&set_member(sample_ml_dsa_65_key(), "alg", algorithm)).await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_invalid_key_length() {
            for (key, name) in [(sample_key(), "x"), (sample_ml_dsa_65_key(), "pub")] {
                let bytes = URL_SAFE_NO_PAD.decode(key[name].as_str().unwrap()).unwrap();

                for bytes in [&[], &bytes[1..], &[&bytes[..], &[0]].concat()] {
                    assert_eq!(
                        verify_key(&set_member(
                            key.clone(),
                            name,
                            URL_SAFE_NO_PAD.encode(bytes),
                        ))
                        .await,
                        Err(UNSUPPORTED_KEY),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_malformed_key() {
            let bytes = URL_SAFE_NO_PAD.encode(signer().public_key().bytes());

            for key in [
                json!(null),
                json!("foo"),
                remove_member(sample_key(), "kty"),
                remove_member(sample_key(), "crv"),
                remove_member(sample_key(), "x"),
                remove_member(sample_ml_dsa_65_key(), "alg"),
                remove_member(sample_ml_dsa_65_key(), "pub"),
                set_member(sample_key(), "kty", 42),
                set_member(sample_key(), "kty", "AKP"),
                set_member(sample_key(), "crv", 42),
                set_member(sample_key(), "x", 42),
                set_member(sample_key(), "x", format!("{bytes}=")),
                set_member(sample_key(), "x", format!("{bytes} ")),
                set_member(sample_key(), "x", format!("+{}", &bytes[1..])),
                set_member(
                    sample_key(),
                    "x",
                    encode_non_canonical(signer().public_key().bytes()),
                ),
                set_member(
                    sample_ml_dsa_65_key(),
                    "pub",
                    encode_non_canonical(ml_dsa_65_signer().public_key().bytes()),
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
                (format!("{header}.{claims}."), INVALID_SIGNATURE),
            ] {
                assert_eq!(verify(&token), Err(error));
            }
        }

        #[tokio::test]
        async fn reject_padded_part() {
            let token = create_token(&ED25519_KEY, issue_time()).await;
            let [header, claims, signature] = split_token(&token);

            for token in [
                // A space makes the header need padding.
                format!(
                    "{}.{claims}.{signature}",
                    URL_SAFE.encode(format!("{} ", sample_header()))
                ),
                sign(&format!(
                    "{header}.{}",
                    URL_SAFE.encode(sample_claims().to_string())
                ))
                .await,
                format!(
                    "{header}.{claims}.{}",
                    URL_SAFE.encode(URL_SAFE_NO_PAD.decode(signature).unwrap())
                ),
            ] {
                assert!(token.contains('='));
                assert_eq!(verify(&token), Err(ClientTokenError::Malformed));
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

            for json in ["", "foo", "{"] {
                for (header, claims) in [(json, claims.as_str()), (header.as_str(), json)] {
                    assert_eq!(
                        verify_parts(header, claims).await,
                        Err(ClientTokenError::Malformed),
                    );
                }
            }

            for (header, claims) in [
                (format!("{header}{header}"), claims.clone()),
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
                (json!(null), claims.clone()),
                (header.clone(), json!([claims["iat"], claims["exp"]])),
                (header, json!(null)),
            ] {
                assert_eq!(
                    verify_parts(&header.to_string(), &claims.to_string()).await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }

        #[tokio::test]
        async fn reject_non_object_key() {
            let key = sample_key();

            assert_eq!(
                verify_key(&json!([key["kty"], key["crv"], key["x"]])).await,
                Err(ClientTokenError::Malformed),
            );
        }

        #[tokio::test]
        async fn reject_duplicate_parameter() {
            let header = set_member(sample_header(), "foo", "bar");

            for name in ["alg", "typ", "jwk", "foo"] {
                assert_eq!(
                    verify_parts(
                        &duplicate_member(&header, name),
                        &sample_claims().to_string(),
                    )
                    .await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }

        #[tokio::test]
        async fn reject_duplicate_key_member() {
            let key = set_member(sample_key(), "foo", "bar");

            for name in ["kty", "crv", "x", "foo"] {
                assert_eq!(
                    verify_parts(
                        &format!(
                            r#"{{"alg":"Ed25519","typ":"piccat-client+jwt","jwk":{}}}"#,
                            duplicate_member(&key, name)
                        ),
                        &sample_claims().to_string(),
                    )
                    .await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }

        #[tokio::test]
        async fn reject_duplicate_claim() {
            let claims = set_member(set_member(sample_claims(), "nbf", 0), "foo", "bar");

            for name in ["iat", "exp", "nbf", "foo"] {
                assert_eq!(
                    verify_parts(
                        &sample_header().to_string(),
                        &duplicate_member(&claims, name),
                    )
                    .await,
                    Err(ClientTokenError::Malformed),
                );
            }
        }
    }
}
