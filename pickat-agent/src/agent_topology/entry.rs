//! An entry of an agent topology.

use serde::Deserialize;

/// An entry of an agent topology.
#[derive(Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentTopologyEntry {
    role: String,
}

impl AgentTopologyEntry {
    /// Creates an entry.
    pub const fn new(role: String) -> Self {
        Self { role }
    }

    /// Returns a role name.
    pub fn role(&self) -> &str {
        &self.role
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_minimal_entry() {
        let entry: AgentTopologyEntry = toml::from_str(r#"role = "trader""#).unwrap();

        assert_eq!(entry.role(), "trader");
    }

    #[test]
    fn reject_unknown_field() {
        assert!(
            toml::from_str::<AgentTopologyEntry>(
                r#"
                    role = "trader"
                    extra = "x"
                "#,
            )
            .is_err(),
        );
    }
}
