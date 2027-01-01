//! A serialized client list.

use alloc::collections::BTreeMap;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedClientList {
    pub clients: BTreeMap<String, SerializedClient>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedClient {
    pub public_key: String,
    pub account: SerializedAccount,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedAccount {
    pub broker: String,
    pub id: String,
}
