//! A serialized client list.

use alloc::collections::BTreeMap;
use serde::Deserialize;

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
