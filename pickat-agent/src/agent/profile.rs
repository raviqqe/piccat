//! An agent profile.

use alloc::collections::BTreeMap;
use uuid::Uuid;

/// An agent profile.
#[derive(Debug, Eq, PartialEq)]
pub struct AgentProfile {
    name: String,
    chat_groups: BTreeMap<String, Uuid>,
}

impl AgentProfile {
    /// Creates a profile.
    pub const fn new(name: String, chat_groups: BTreeMap<String, Uuid>) -> Self {
        Self { name, chat_groups }
    }

    /// Returns a name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns chat groups by name.
    pub const fn chat_groups(&self) -> &BTreeMap<String, Uuid> {
        &self.chat_groups
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_name() {
        assert_eq!(
            AgentProfile::new("alpha".into(), BTreeMap::new()).name(),
            "alpha",
        );
    }

    #[test]
    fn store_chat_groups() {
        let group_id = Uuid::now_v7();
        let profile = AgentProfile::new("alpha".into(), [("traders".into(), group_id)].into());

        assert_eq!(
            profile.chat_groups(),
            &[("traders".into(), group_id)].into(),
        );
    }
}
