//! Serialized claims of a client token.

use jiff::{Timestamp, fmt::serde::timestamp::second};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
pub struct SerializedClaims {
    #[serde(with = "second::required")]
    pub iat: Timestamp,
    #[serde(with = "second::required")]
    pub exp: Timestamp,
}
