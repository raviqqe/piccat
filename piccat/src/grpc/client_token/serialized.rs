//! A serialized client token.

use super::unique_object::UniqueObject;
use jiff::{Timestamp, fmt::serde::timestamp::second};
use serde::{Deserialize, Deserializer, de::IgnoredAny};

#[derive(Deserialize)]
pub struct SerializedHeader {
    pub alg: String,
    pub typ: Option<String>,
    pub jwk: UniqueObject<SerializedPublicKey>,
    #[serde(default, deserialize_with = "deserialize_some")]
    pub crit: Option<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(tag = "kty", rename_all = "UPPERCASE")]
pub enum SerializedPublicKey {
    Akp {
        alg: String,
        r#pub: String,
    },
    Okp {
        crv: String,
        x: String,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
pub struct SerializedClaims {
    #[serde(with = "second::required")]
    pub iat: Timestamp,
    #[serde(with = "second::required")]
    pub exp: Timestamp,
    #[serde(default, with = "second::optional")]
    pub nbf: Option<Timestamp>,
    #[serde(default, deserialize_with = "deserialize_some")]
    pub aud: Option<IgnoredAny>,
}

// An option decodes a null value into none by itself.
fn deserialize_some<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<IgnoredAny>, D::Error> {
    IgnoredAny::deserialize(deserializer).map(Some)
}
