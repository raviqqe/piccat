//! An entry of an agent topology.

use alloc::collections::BTreeSet;
use serde::Deserialize;

/// An entry of an agent topology.
#[derive(Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentTopologyEntry {
    prompt: String,
    chat_groups: BTreeSet<String>,
}

impl AgentTopologyEntry {
    /// Creates an entry.
    pub const fn new(prompt: String, chat_groups: BTreeSet<String>) -> Self {
        Self {
            prompt,
            chat_groups,
        }
    }

    /// Returns a prompt name.
    pub fn prompt(&self) -> &str {
        &self.prompt
    }

    /// Returns chat group names.
    pub const fn chat_groups(&self) -> &BTreeSet<String> {
        &self.chat_groups
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_minimal_entry() {
        let entry: AgentTopologyEntry =
            serde_json::from_str(r#"{"prompt": "trader", "chat_groups": []}"#).unwrap();

        assert_eq!(entry.prompt(), "trader");
        assert!(entry.chat_groups().is_empty());
    }

    #[test]
    fn deserialize_entry_with_chat_groups() {
        let entry: AgentTopologyEntry =
            serde_json::from_str(r#"{"prompt": "trader", "chat_groups": ["traders", "ops"]}"#)
                .unwrap();

        assert_eq!(
            entry.chat_groups(),
            &["ops".into(), "traders".into()].into(),
        );
    }

    #[test]
    fn reject_unknown_field() {
        assert!(
            serde_json::from_str::<AgentTopologyEntry>(
                r#"{"prompt":"trader","chat_groups":[],"extra":"x"}"#,
            )
            .is_err(),
        );
    }
}
