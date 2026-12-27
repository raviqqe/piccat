//! A client list document.

use super::ClientListError;
use alloc::collections::BTreeMap;
use serde::Deserialize;

// These types must not implement `Debug` to keep account numbers out of logs.

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Document {
    pub clients: BTreeMap<String, ClientEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientEntry {
    pub id: String,
    pub account: AccountEntry,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountEntry {
    pub broker: String,
    pub id: String,
}

impl Document {
    pub fn parse(source: &str) -> Result<Self, ClientListError> {
        toml::from_str(source).map_err(|error: toml::de::Error| {
            ClientListError::Parse(
                error
                    .span()
                    .and_then(|span| source.get(..span.start))
                    .map_or(1, |source| source.split('\n').count()),
            )
        })
    }
}
