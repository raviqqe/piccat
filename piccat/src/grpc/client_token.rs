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
    errors::Error,
    jwk::{
        AlgorithmParameters, CommonParameters, EllipticCurve, EllipticCurveKeyParameters,
        EllipticCurveKeyType, Jwk, OctetKeyPairParameters, OctetKeyPairType,
    },
};
use piccat_core::{KeyAlgorithm, PublicKey, PublicKeyError, Signer, SignerError};
use serde_json::json;

/// A prefix of a token in authorization metadata.
pub const TOKEN_PREFIX: &str = "Bearer ";

const TOKEN_TYPE: &str = "piccat-client+jwt";
const COORDINATE_LENGTH: usize = 32;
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
                jwk: Some(encode_key(key)),
                ..Header::new(signature_algorithm(key.algorithm()))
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

    let jwk = header.jwk.as_ref().ok_or(PublicKeyError::UnsupportedKey)?;
    let key = decode_key(jwk)?;
    let claims = decode::<SerializedClaims>(
        token,
        &DecodingKey::from_jwk(jwk)?,
        // The library checks times against the system clock only.
        &Validation {
            validate_exp: false,
            ..Validation::new(signature_algorithm(key.algorithm()))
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
        Ok((&key).into())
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

fn encode_key(key: &PublicKey) -> Jwk {
    Jwk {
        common: CommonParameters::default(),
        algorithm: match key.algorithm() {
            KeyAlgorithm::EcdsaP256 => {
                let (x, y) = key.bytes().split_at(COORDINATE_LENGTH);

                AlgorithmParameters::EllipticCurve(EllipticCurveKeyParameters {
                    key_type: EllipticCurveKeyType::EC,
                    curve: EllipticCurve::P256,
                    x: URL_SAFE_NO_PAD.encode(x),
                    y: URL_SAFE_NO_PAD.encode(y),
                })
            }
            KeyAlgorithm::Ed25519 => AlgorithmParameters::OctetKeyPair(OctetKeyPairParameters {
                key_type: OctetKeyPairType::OctetKeyPair,
                curve: EllipticCurve::Ed25519,
                x: URL_SAFE_NO_PAD.encode(key.bytes()),
            }),
        },
    }
}

// The library ignores curves and lengths of coordinates.
fn decode_key(key: &Jwk) -> Result<PublicKey, ClientTokenError> {
    let (algorithm, coordinates) = match &key.algorithm {
        AlgorithmParameters::EllipticCurve(EllipticCurveKeyParameters {
            curve: EllipticCurve::P256,
            x,
            y,
            ..
        }) => (KeyAlgorithm::EcdsaP256, vec![x, y]),
        AlgorithmParameters::OctetKeyPair(OctetKeyPairParameters {
            curve: EllipticCurve::Ed25519,
            x,
            ..
        }) => (KeyAlgorithm::Ed25519, vec![x]),
        _ => return Err(PublicKeyError::UnsupportedKey.into()),
    };
    let coordinates = coordinates
        .into_iter()
        .map(|coordinate| URL_SAFE_NO_PAD.decode(coordinate))
        .collect::<Result<Vec<_>, _>>()
        .map_err(Error::from)?;

    if coordinates
        .iter()
        .all(|coordinate| coordinate.len() == COORDINATE_LENGTH)
    {
        Ok(PublicKey::new(algorithm, &coordinates.concat())?)
    } else {
        Err(PublicKeyError::UnsupportedKey.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{create_token, issue_time};
    use aws_lc_rs::{
        hmac,
        rand::SystemRandom,
        signature::{
            ECDSA_P256_SHA256_ASN1_SIGNING, ECDSA_P256_SHA256_FIXED_SIGNING,
            ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair, KeyPair,
        },
    };
    use jsonwebtoken::errors::ErrorKind;
    use piccat_core::{
        LocalSigner,
        test::{ECDSA_P256_KEY, ED25519_KEY},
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

    fn ecdsa_key(key_pair: &EcdsaKeyPair) -> PublicKey {
        PublicKey::new(
            KeyAlgorithm::EcdsaP256,
            &key_pair.public_key().as_ref()[1..],
        )
        .unwrap()
    }

    fn generate_key(algorithm: KeyAlgorithm) -> PublicKey {
        match algorithm {
            KeyAlgorithm::EcdsaP256 => {
                ecdsa_key(&EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING).unwrap())
            }
            KeyAlgorithm::Ed25519 => PublicKey::new(
                algorithm,
                Ed25519KeyPair::generate().unwrap().public_key().as_ref(),
            )
            .unwrap(),
        }
    }

    fn sample_key(key: &PublicKey) -> Value {
        match key.algorithm() {
            KeyAlgorithm::EcdsaP256 => json!({
                "kty": "EC",
                "crv": "P-256",
                "x": URL_SAFE_NO_PAD.encode(&key.bytes()[..32]),
                "y": URL_SAFE_NO_PAD.encode(&key.bytes()[32..]),
            }),
            KeyAlgorithm::Ed25519 => json!({
                "kty": "OKP",
                "crv": "Ed25519",
                "x": URL_SAFE_NO_PAD.encode(key.bytes()),
            }),
        }
    }

    fn sample_header(key: &PublicKey) -> Value {
        json!({
            "alg": match key.algorithm() {
                KeyAlgorithm::EcdsaP256 => "ES256",
                KeyAlgorithm::Ed25519 => "EdDSA",
            },
            "typ": "piccat-client+jwt",
            "jwk": sample_key(key),
        })
    }

    fn sample_claims() -> Value {
        json!({ "iat": 1_767_225_600, "exp": 1_767_225_900 })
    }

    fn coordinate_names(key: &Value) -> impl Iterator<Item = &'static str> {
        ["x", "y"]
            .into_iter()
            .filter(|name| key.get(name).is_some())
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

    fn encode_input(header: &Value) -> String {
        encode_token(&[
            header.to_string().as_bytes(),
            sample_claims().to_string().as_bytes(),
        ])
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

    fn sign_with_ecdsa_key(key_pair: &EcdsaKeyPair, header: &Value) -> String {
        let input = encode_input(header);

        format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(
                key_pair
                    .sign(&SystemRandom::new(), input.as_bytes())
                    .unwrap()
            )
        )
    }

    fn verify(token: &str) -> Result<ClientId, ClientTokenError> {
        verify_token(token, issue_time())
    }

    async fn verify_parts(
        signer: &LocalSigner,
        header: &str,
        claims: &str,
    ) -> Result<ClientId, ClientTokenError> {
        verify(&sign_parts(signer, header, claims).await)
    }

    async fn verify_header(
        signer: &LocalSigner,
        header: &Value,
    ) -> Result<ClientId, ClientTokenError> {
        verify_parts(signer, &header.to_string(), &sample_claims().to_string()).await
    }

    async fn verify_key(signer: &LocalSigner, key: &Value) -> Result<ClientId, ClientTokenError> {
        verify_header(
            signer,
            &set_member(sample_header(signer.public_key()), "jwk", key.clone()),
        )
        .await
    }

    async fn verify_claims(claims: &Value) -> Result<ClientId, ClientTokenError> {
        verify(&sign_claims(&claims.to_string()).await)
    }

    fn extract_error_kind(result: Result<ClientId, ClientTokenError>) -> Option<ErrorKind> {
        match result {
            Err(ClientTokenError::Jwt(error)) => Some(error.into_kind()),
            _ => None,
        }
    }

    #[tokio::test]
    async fn verify_signed_token() {
        for signer in signers() {
            assert_eq!(
                verify(&sign_token(&signer, issue_time()).await.unwrap()),
                Ok(signer.public_key().into()),
            );
        }
    }

    #[tokio::test]
    async fn verify_sample_token() {
        for signer in signers() {
            assert_eq!(
                verify_header(&signer, &sample_header(signer.public_key())).await,
                Ok(signer.public_key().into()),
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
                assert!(verify_token(&token, time).is_ok());
            }
        }

        #[tokio::test]
        async fn accept_token_after_system_time() {
            let time = Timestamp::MAX - LIFETIME;

            assert!(
                verify_token(
                    &sign_claims(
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
                    &sign_claims(&set_member(sample_claims(), "nbf", 0).to_string()).await,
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
            for name in ["iat", "exp", "nbf"] {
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
                )),
                Some(ErrorKind::Json(_)),
            ));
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
            for key in [&ECDSA_P256_KEY, &ED25519_KEY] {
                let [header, claims, signature] =
                    decode_token(&create_token(key, issue_time()).await);
                let (first, rest) = signature.split_first().unwrap();

                for signature in [
                    [&[first ^ 1], rest].concat(),
                    rest.into(),
                    [signature.as_slice(), &[0]].concat(),
                ] {
                    assert_eq!(
                        verify(&encode_token(&[&header, &claims, &signature])),
                        Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_tampered_header() {
            for key in [&ECDSA_P256_KEY, &ED25519_KEY] {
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
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                );
            }
        }

        #[tokio::test]
        async fn reject_tampered_claims() {
            for key in [&ECDSA_P256_KEY, &ED25519_KEY] {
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
                        Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_signature_of_other_key() {
            for signer in signers() {
                assert_eq!(
                    verify_key(
                        &signer,
                        &sample_key(&generate_key(signer.public_key().algorithm())),
                    )
                    .await,
                    Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into())),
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

                assert_eq!(
                    verify(&sign_with_ecdsa_key(
                        &key_pair,
                        &sample_header(&ecdsa_key(&key_pair)),
                    ))
                    .map(|_| ()),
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
                        verify(&encode_token(&[
                            header.as_bytes(),
                            claims.to_string().as_bytes(),
                            &signature,
                        ])),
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
                    verify(&encode_token(&[header.as_bytes(), b"{}", &signature])),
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
                    ("kid", json!("foo")),
                    ("jku", json!("https://example.com/keys")),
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
                        Ok(signer.public_key().into()),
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

    mod key {
        use super::*;

        const UNSUPPORTED_KEY: ClientTokenError =
            ClientTokenError::PublicKey(PublicKeyError::UnsupportedKey);

        #[tokio::test]
        async fn accept_unknown_key_member() {
            for signer in signers() {
                for (name, value) in [
                    ("use", json!("sig")),
                    ("kid", json!("foo")),
                    ("foo", json!({ "bar": [42] })),
                ] {
                    assert_eq!(
                        verify_key(
                            &signer,
                            &set_member(sample_key(signer.public_key()), name, value),
                        )
                        .await,
                        Ok(signer.public_key().into()),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_missing_key() {
            for signer in signers() {
                for header in [
                    remove_member(sample_header(signer.public_key()), "jwk"),
                    set_member(sample_header(signer.public_key()), "jwk", Value::Null),
                ] {
                    assert_eq!(verify_header(&signer, &header).await, Err(UNSUPPORTED_KEY));
                }
            }
        }

        #[tokio::test]
        async fn reject_incomplete_key() {
            for signer in signers() {
                let key = sample_key(signer.public_key());

                for name in key.as_object().unwrap().keys() {
                    assert_eq!(
                        verify_key(&signer, &remove_member(key.clone(), name)).await,
                        Err(UNSUPPORTED_KEY),
                    );
                }
            }
        }

        #[tokio::test]
        async fn reject_unsupported_key_type() {
            for signer in signers() {
                let key = sample_key(signer.public_key());

                for r#type in ["EC", "OKP", "RSA", "oct", "ec", "okp"]
                    .into_iter()
                    .filter(|r#type| key["kty"] != *r#type)
                {
                    assert_eq!(
                        verify_key(&signer, &set_member(key.clone(), "kty", r#type)).await,
                        Err(UNSUPPORTED_KEY),
                    );
                }
            }
        }

        #[test]
        fn reject_symmetric_key() {
            let key = &sample_key(signer().public_key())["x"];
            let input = encode_input(&json!({
                "alg": "HS256",
                "typ": "piccat-client+jwt",
                "jwk": { "kty": "oct", "k": key },
            }));

            assert_eq!(
                verify(&format!(
                    "{input}.{}",
                    URL_SAFE_NO_PAD.encode(hmac::sign(
                        &hmac::Key::new(hmac::HMAC_SHA256, signer().public_key().bytes()),
                        input.as_bytes(),
                    ))
                )),
                Err(UNSUPPORTED_KEY),
            );
        }

        #[tokio::test]
        async fn reject_unsupported_curve() {
            for signer in signers() {
                let key = sample_key(signer.public_key());

                for curve in ["P-256", "P-384", "P-521", "Ed25519", "Ed448", "X25519"]
                    .into_iter()
                    .filter(|curve| key["crv"] != *curve)
                {
                    assert_eq!(
                        verify_key(&signer, &set_member(key.clone(), "crv", curve)).await,
                        Err(UNSUPPORTED_KEY),
                    );
                }
            }
        }

        #[test]
        fn reject_key_of_other_curve() {
            let key_pair = EcdsaKeyPair::generate(&ECDSA_P384_SHA384_FIXED_SIGNING).unwrap();
            let (x, y) = key_pair.public_key().as_ref()[1..].split_at(48);

            for (algorithm, curve) in [
                ("ES384", "P-384"),
                ("ES384", "P-256"),
                ("ES256", "P-384"),
                ("ES256", "P-256"),
            ] {
                assert_eq!(
                    verify(&sign_with_ecdsa_key(
                        &key_pair,
                        &json!({
                            "alg": algorithm,
                            "typ": "piccat-client+jwt",
                            "jwk": {
                                "kty": "EC",
                                "crv": curve,
                                "x": URL_SAFE_NO_PAD.encode(x),
                                "y": URL_SAFE_NO_PAD.encode(y),
                            },
                        }),
                    )),
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_invalid_key_length() {
            for signer in signers() {
                let key = sample_key(signer.public_key());

                for name in coordinate_names(&key) {
                    let bytes = URL_SAFE_NO_PAD.decode(key[name].as_str().unwrap()).unwrap();

                    for bytes in [
                        &[],
                        &bytes[1..],
                        &[&bytes[..], &[0]].concat(),
                        signer.public_key().der(),
                    ] {
                        assert_eq!(
                            verify_key(
                                &signer,
                                &set_member(key.clone(), name, URL_SAFE_NO_PAD.encode(bytes)),
                            )
                            .await,
                            Err(UNSUPPORTED_KEY),
                        );
                    }
                }
            }
        }

        #[tokio::test]
        async fn reject_invalid_coordinate_lengths() {
            let signer = LocalSigner::from_pem(&ECDSA_P256_KEY).unwrap();

            for length in [0, 16, 48, 64] {
                let (x, y) = signer.public_key().bytes().split_at(length);

                assert_eq!(
                    verify_key(
                        &signer,
                        &json!({
                            "kty": "EC",
                            "crv": "P-256",
                            "x": URL_SAFE_NO_PAD.encode(x),
                            "y": URL_SAFE_NO_PAD.encode(y),
                        }),
                    )
                    .await,
                    Err(UNSUPPORTED_KEY),
                );
            }
        }

        #[tokio::test]
        async fn reject_malformed_key() {
            for signer in signers() {
                let key = sample_key(signer.public_key());

                assert!(matches!(
                    extract_error_kind(verify_key(&signer, &json!("foo")).await),
                    Some(ErrorKind::Json(_)),
                ));

                for name in coordinate_names(&key) {
                    for suffix in ["=", " "] {
                        assert!(matches!(
                            extract_error_kind(
                                verify_key(
                                    &signer,
                                    &set_member(
                                        key.clone(),
                                        name,
                                        format!("{}{suffix}", key[name].as_str().unwrap()),
                                    ),
                                )
                                .await,
                            ),
                            Some(ErrorKind::Base64(_)),
                        ));
                    }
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
                    verify(&token),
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
                    extract_error_kind(verify(&token)),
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
                    extract_error_kind(verify(&token)),
                    Some(ErrorKind::Json(_)),
                ));
            }

            assert_eq!(
                verify(&format!("{header}.{claims}.")),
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
                        extract_error_kind(verify(&token)),
                        Some(ErrorKind::Base64(_)),
                    ));
                }
            }

            assert!(matches!(
                extract_error_kind(verify(&format!(" {token}"))),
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
