//! An agent role.

use alloc::collections::BTreeSet;
use serde::Deserialize;

/// An agent role.
#[derive(Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentRole {
    prompt: String,
    chat_groups: BTreeSet<String>,
    tools: BTreeSet<String>,
}

impl AgentRole {
    /// Creates a role.
    pub const fn new(
        prompt: String,
        chat_groups: BTreeSet<String>,
        tools: BTreeSet<String>,
    ) -> Self {
        Self {
            prompt,
            chat_groups,
            tools,
        }
    }

    /// Returns a prompt.
    pub fn prompt(&self) -> &str {
        &self.prompt
    }

    /// Returns chat group names.
    pub const fn chat_groups(&self) -> &BTreeSet<String> {
        &self.chat_groups
    }

    /// Returns tool names.
    pub const fn tools(&self) -> &BTreeSet<String> {
        &self.tools
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_minimal_role() {
        let role: AgentRole = toml::from_str(
            r#"
                prompt = "trader"
                chat_groups = []
                tools = []
            "#,
        )
        .unwrap();

        assert_eq!(role.prompt(), "trader");
        assert!(role.chat_groups().is_empty());
        assert!(role.tools().is_empty());
    }

    #[test]
    fn deserialize_role_with_chat_groups_and_tools() {
        let role: AgentRole = toml::from_str(
            r#"
                prompt = "trader"
                chat_groups = ["traders", "ops"]
                tools = ["portfolio_query", "sleep_command"]
            "#,
        )
        .unwrap();

        assert_eq!(role.chat_groups(), &["ops".into(), "traders".into()].into(),);
        assert_eq!(
            role.tools(),
            &["portfolio_query".into(), "sleep_command".into()].into(),
        );
    }

    #[test]
    fn reject_unknown_field() {
        assert!(
            toml::from_str::<AgentRole>(
                r#"
                    prompt = "trader"
                    chat_groups = []
                    tools = []
                    extra = "x"
                "#,
            )
            .is_err(),
        );
    }
}
