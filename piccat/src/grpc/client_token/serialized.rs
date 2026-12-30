//! A serialized client token.

use super::object::Object;
use serde::{Deserialize, Deserializer, de::IgnoredAny};

#[derive(Deserialize)]
pub struct SerializedHeader {
    pub alg: String,
    pub typ: Option<String>,
    pub jwk: Object<SerializedPublicKey>,
    #[serde(default, deserialize_with = "deserialize_some")]
    pub crit: Option<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(tag = "kty")]
pub enum SerializedPublicKey {
    #[serde(rename = "AKP")]
    Akp { alg: String, r#pub: String },
    #[serde(rename = "OKP")]
    Okp { crv: String, x: String },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
pub struct SerializedClaims {
    pub iat: i64,
    pub exp: i64,
}

// An option decodes a null value into none by itself.
fn deserialize_some<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<IgnoredAny>, D::Error> {
    IgnoredAny::deserialize(deserializer).map(Some)
}
