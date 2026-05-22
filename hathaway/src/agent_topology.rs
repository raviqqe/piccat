//! An agent topology.

mod entry;
mod error;

pub use self::{entry::AgentTopologyEntry, error::AgentTopologyError};
use alloc::collections::{BTreeMap, BTreeSet};
use core::str::FromStr;
use serde::Deserialize;

const MAX_NAME_LENGTH: usize = 64;

/// An agent topology.
#[derive(Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentTopology {
    prompts: BTreeMap<String, String>,
    agents: BTreeMap<String, AgentTopologyEntry>,
    chat_groups: BTreeSet<String>,
}

impl AgentTopology {
    /// Creates a topology.
    pub fn try_new(
        prompts: BTreeMap<String, String>,
        agents: BTreeMap<String, AgentTopologyEntry>,
        chat_groups: BTreeSet<String>,
    ) -> Result<Self, AgentTopologyError> {
        let topology = Self {
            prompts,
            agents,
            chat_groups,
        };

        topology.validate()?;

        Ok(topology)
    }

    /// Returns prompts by name.
    pub const fn prompts(&self) -> &BTreeMap<String, String> {
        &self.prompts
    }

    /// Returns agent entries by name.
    pub const fn agents(&self) -> &BTreeMap<String, AgentTopologyEntry> {
        &self.agents
    }

    /// Returns chat group names.
    pub const fn chat_groups(&self) -> &BTreeSet<String> {
        &self.chat_groups
    }

    /// Returns a prompt of an agent.
    pub fn agent_prompt(&self, agent: &str) -> Option<&str> {
        self.prompts
            .get(self.agents.get(agent)?.prompt())
            .map(String::as_str)
    }

    /// Validates a topology.
    pub fn validate(&self) -> Result<(), AgentTopologyError> {
        for name in self.prompts.keys() {
            if !is_valid_name(name) {
                return Err(AgentTopologyError::InvalidPromptName(name.clone()));
            }
        }

        for name in self.agents.keys() {
            if !is_valid_name(name) {
                return Err(AgentTopologyError::InvalidAgentName(name.clone()));
            }
        }

        for name in &self.chat_groups {
            if !is_valid_name(name) {
                return Err(AgentTopologyError::InvalidChatGroupName(name.clone()));
            }
        }

        for (agent, entry) in &self.agents {
            if !self.prompts.contains_key(entry.prompt()) {
                return Err(AgentTopologyError::UnknownPrompt {
                    agent: agent.clone(),
                    prompt: entry.prompt().into(),
                });
            }

            if let Some(chat_group) = entry
                .chat_groups()
                .iter()
                .find(|chat_group| !self.chat_groups.contains(chat_group.as_str()))
            {
                return Err(AgentTopologyError::UnknownChatGroup {
                    agent: agent.clone(),
                    chat_group: chat_group.clone(),
                });
            }
        }

        Ok(())
    }
}

fn is_valid_name(name: &str) -> bool {
    let mut characters = name.chars();

    characters
        .next()
        .is_some_and(|character| character.is_ascii_alphabetic())
        && characters
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
        && name.len() <= MAX_NAME_LENGTH
}

impl FromStr for AgentTopology {
    type Err = AgentTopologyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let topology: Self = serde_json::from_str(value)?;

        topology.validate()?;

        Ok(topology)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_entry(prompt: &str, chat_groups: &[&str]) -> AgentTopologyEntry {
        AgentTopologyEntry::new(
            prompt.into(),
            chat_groups.iter().map(|name| (*name).into()).collect(),
        )
    }

    fn sample_topology() -> AgentTopology {
        AgentTopology::try_new(
            [("trader".into(), "act".into())].into(),
            [("alpha".into(), sample_entry("trader", &["traders"]))].into(),
            ["traders".into()].into(),
        )
        .unwrap()
    }

    #[test]
    fn build_empty() {
        let topology =
            AgentTopology::try_new(Default::default(), Default::default(), Default::default())
                .unwrap();

        assert!(topology.prompts().is_empty());
        assert!(topology.agents().is_empty());
        assert!(topology.chat_groups().is_empty());
    }

    #[test]
    fn build_with_multiple_agents_sharing_prompt() {
        let topology = AgentTopology::try_new(
            [("trader".into(), "act".into())].into(),
            [
                ("alpha".into(), sample_entry("trader", &["traders"])),
                ("beta".into(), sample_entry("trader", &["traders"])),
            ]
            .into(),
            ["traders".into()].into(),
        )
        .unwrap();

        assert_eq!(topology.agents().len(), 2);
        assert_eq!(topology.prompts().len(), 1);
    }

    #[test]
    fn reject_unknown_prompt() {
        assert_eq!(
            AgentTopology::try_new(
                Default::default(),
                [("alpha".into(), sample_entry("missing", &[]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::UnknownPrompt {
                agent: "alpha".into(),
                prompt: "missing".into(),
            },
        );
    }

    #[test]
    fn reject_unknown_chat_group() {
        assert_eq!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [("alpha".into(), sample_entry("trader", &["missing"]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::UnknownChatGroup {
                agent: "alpha".into(),
                chat_group: "missing".into(),
            },
        );
    }

    #[test]
    fn allow_orphan_prompts_and_chat_groups() {
        let topology = AgentTopology::try_new(
            [
                ("trader".into(), "act".into()),
                ("analyst".into(), "analyze".into()),
            ]
            .into(),
            [("alpha".into(), sample_entry("trader", &["traders"]))].into(),
            ["traders".into(), "analysts".into()].into(),
        )
        .unwrap();

        assert_eq!(topology.prompts().len(), 2);
        assert_eq!(topology.chat_groups().len(), 2);
    }

    #[test]
    fn resolve_agent_prompt() {
        assert_eq!(sample_topology().agent_prompt("alpha"), Some("act"));
    }

    #[test]
    fn resolve_unknown_agent_prompt_as_none() {
        assert_eq!(sample_topology().agent_prompt("missing"), None);
    }

    #[test]
    fn parse_from_json() {
        let topology: AgentTopology = r#"{
            "prompts": {"trader": "act"},
            "agents": {"alpha": {"prompt": "trader", "chat_groups": ["traders"]}},
            "chat_groups": ["traders"]
        }"#
        .parse()
        .unwrap();

        assert_eq!(topology.agent_prompt("alpha"), Some("act"));
        assert_eq!(
            topology.agents()["alpha"].chat_groups(),
            &["traders".into()].into(),
        );
    }

    #[test]
    fn parse_with_multiple_agents_from_json() {
        let topology: AgentTopology = r#"{
            "prompts": {"trader": "act", "analyst": "analyze"},
            "agents": {
                "alpha": {"prompt": "trader", "chat_groups": ["traders"]},
                "beta": {"prompt": "analyst", "chat_groups": ["traders", "analysts"]}
            },
            "chat_groups": ["traders", "analysts"]
        }"#
        .parse()
        .unwrap();

        assert_eq!(topology.agents().len(), 2);
        assert_eq!(topology.agent_prompt("alpha"), Some("act"));
        assert_eq!(topology.agent_prompt("beta"), Some("analyze"));
    }

    #[test]
    fn reject_unknown_prompt_from_json() {
        assert_eq!(
            r#"{
                "prompts": {},
                "agents": {"alpha": {"prompt": "missing", "chat_groups": []}},
                "chat_groups": []
            }"#
            .parse::<AgentTopology>()
            .unwrap_err(),
            AgentTopologyError::UnknownPrompt {
                agent: "alpha".into(),
                prompt: "missing".into(),
            },
        );
    }

    #[test]
    fn reject_unknown_chat_group_from_json() {
        assert_eq!(
            r#"{
                "prompts": {"trader": "act"},
                "agents": {"alpha": {"prompt": "trader", "chat_groups": ["missing"]}},
                "chat_groups": []
            }"#
            .parse::<AgentTopology>()
            .unwrap_err(),
            AgentTopologyError::UnknownChatGroup {
                agent: "alpha".into(),
                chat_group: "missing".into(),
            },
        );
    }

    #[test]
    fn reject_invalid_json() {
        assert!(matches!(
            "not json".parse::<AgentTopology>().unwrap_err(),
            AgentTopologyError::Parse(_),
        ));
    }

    #[test]
    fn reject_invalid_prompt_name() {
        assert_eq!(
            AgentTopology::try_new(
                [("bad name".into(), "act".into())].into(),
                Default::default(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidPromptName("bad name".into()),
        );
    }

    #[test]
    fn reject_invalid_agent_name() {
        assert_eq!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [("bad name".into(), sample_entry("trader", &[]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidAgentName("bad name".into()),
        );
    }

    #[test]
    fn reject_invalid_chat_group_name() {
        assert_eq!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [("alpha".into(), sample_entry("trader", &[]))].into(),
                ["bad name".into()].into(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidChatGroupName("bad name".into()),
        );
    }

    #[test]
    fn reject_agent_name_with_backtick() {
        assert!(matches!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [("alpha`bob".into(), sample_entry("trader", &[]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidAgentName(name) if name == "alpha`bob",
        ));
    }

    #[test]
    fn reject_agent_name_with_newline() {
        assert!(matches!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [("alpha\nbeta".into(), sample_entry("trader", &[]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidAgentName(name) if name == "alpha\nbeta",
        ));
    }

    #[test]
    fn reject_empty_agent_name() {
        assert_eq!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [(String::new(), sample_entry("trader", &[]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidAgentName(String::new()),
        );
    }

    #[test]
    fn reject_agent_name_starting_with_digit() {
        assert!(matches!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [("1alpha".into(), sample_entry("trader", &[]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidAgentName(name) if name == "1alpha",
        ));
    }

    #[test]
    fn reject_agent_name_over_length_limit() {
        let name = "a".repeat(MAX_NAME_LENGTH + 1);

        assert!(matches!(
            AgentTopology::try_new(
                [("trader".into(), "act".into())].into(),
                [(name.clone(), sample_entry("trader", &[]))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidAgentName(rejected) if rejected == name,
        ));
    }

    #[test]
    fn accept_agent_name_with_hyphen_and_underscore() {
        AgentTopology::try_new(
            [("trader".into(), "act".into())].into(),
            [("macro-trader_v2".into(), sample_entry("trader", &[]))].into(),
            Default::default(),
        )
        .unwrap();
    }

    #[test]
    fn accept_agent_name_at_length_limit() {
        let name = "a".repeat(MAX_NAME_LENGTH);

        AgentTopology::try_new(
            [("trader".into(), "act".into())].into(),
            [(name.clone(), sample_entry("trader", &[]))].into(),
            Default::default(),
        )
        .unwrap();
    }

    #[test]
    fn reject_unknown_top_level_field() {
        assert!(
            r#"{
                "prompts": {},
                "agents": {},
                "chat_groups": [],
                "extra": "x"
            }"#
            .parse::<AgentTopology>()
            .is_err(),
        );
    }
}
