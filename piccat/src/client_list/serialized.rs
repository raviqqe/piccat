//! A serialized client list.

use super::ClientListError;
use alloc::collections::BTreeMap;
use serde::Deserialize;
use toml::{de::Error, from_str};

// These types omit debug formatting to keep account numbers out of logs.

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedClientList {
    pub clients: BTreeMap<String, SerializedClient>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedClient {
    pub id: String,
    pub account: SerializedAccount,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedAccount {
    pub broker: String,
    pub id: String,
}

impl SerializedClientList {
    pub fn parse(source: &str) -> Result<Self, ClientListError> {
        from_str(source).map_err(|error: Error| {
            ClientListError::Parse(
                error
                    .span()
                    .and_then(|span| source.get(..span.start))
                    .map_or(1, |source| source.split('\n').count()),
            )
        })
    }
}
