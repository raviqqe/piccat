//! An agent topology.

mod entry;
mod error;

pub use self::{entry::AgentTopologyEntry, error::AgentTopologyError};
use crate::{AgentRole, tool_names};
use alloc::collections::{BTreeMap, BTreeSet};
use core::str::FromStr;
use serde::Deserialize;

const MAX_NAME_LENGTH: usize = 64;

/// An agent topology.
#[derive(Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentTopology {
    roles: BTreeMap<String, AgentRole>,
    agents: BTreeMap<String, AgentTopologyEntry>,
    chat_groups: BTreeSet<String>,
}

impl AgentTopology {
    /// Creates a topology.
    pub fn try_new(
        roles: BTreeMap<String, AgentRole>,
        agents: BTreeMap<String, AgentTopologyEntry>,
        chat_groups: BTreeSet<String>,
    ) -> Result<Self, AgentTopologyError> {
        let topology = Self {
            roles,
            agents,
            chat_groups,
        };

        topology.validate()?;

        Ok(topology)
    }

    /// Returns roles by name.
    pub const fn roles(&self) -> &BTreeMap<String, AgentRole> {
        &self.roles
    }

    /// Returns agent entries by name.
    pub const fn agents(&self) -> &BTreeMap<String, AgentTopologyEntry> {
        &self.agents
    }

    /// Returns chat group names.
    pub const fn chat_groups(&self) -> &BTreeSet<String> {
        &self.chat_groups
    }

    /// Validates a topology.
    pub fn validate(&self) -> Result<(), AgentTopologyError> {
        for name in self.roles.keys() {
            if !is_valid_name(name) {
                return Err(AgentTopologyError::InvalidRoleName(name.clone()));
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

        let known_tools = tool_names();

        for (role_name, role) in &self.roles {
            if let Some(chat_group) = role
                .chat_groups()
                .iter()
                .find(|chat_group| !self.chat_groups.contains(chat_group.as_str()))
            {
                return Err(AgentTopologyError::UnknownChatGroup {
                    role: role_name.clone(),
                    chat_group: chat_group.clone(),
                });
            }

            if let Some(tool) = role
                .tools()
                .iter()
                .find(|tool| !known_tools.contains(*tool))
            {
                return Err(AgentTopologyError::UnknownTool {
                    role: role_name.clone(),
                    tool: tool.clone(),
                });
            }
        }

        for (agent, entry) in &self.agents {
            if !self.roles.contains_key(entry.role()) {
                return Err(AgentTopologyError::UnknownRole {
                    agent: agent.clone(),
                    role: entry.role().into(),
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
        let topology: Self = toml::from_str(value)?;

        topology.validate()?;

        Ok(topology)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_role(prompt: &str, chat_groups: &[&str], tools: &[&str]) -> AgentRole {
        AgentRole::new(
            prompt.into(),
            chat_groups.iter().map(|name| (*name).into()).collect(),
            tools.iter().map(|name| (*name).into()).collect(),
        )
    }

    fn sample_entry(role: &str) -> AgentTopologyEntry {
        AgentTopologyEntry::new(role.into())
    }

    fn sample_topology() -> AgentTopology {
        AgentTopology::try_new(
            [(
                "trader".into(),
                sample_role("Trade.", &["traders"], &["sleep_command"]),
            )]
            .into(),
            [("alpha".into(), sample_entry("trader"))].into(),
            ["traders".into()].into(),
        )
        .unwrap()
    }

    #[test]
    fn build_empty() {
        let topology =
            AgentTopology::try_new(Default::default(), Default::default(), Default::default())
                .unwrap();

        assert!(topology.roles().is_empty());
        assert!(topology.agents().is_empty());
        assert!(topology.chat_groups().is_empty());
    }

    #[test]
    fn build_with_multiple_agents_sharing_role() {
        let topology = AgentTopology::try_new(
            [(
                "trader".into(),
                sample_role("Trade.", &["traders"], &["sleep_command"]),
            )]
            .into(),
            [
                ("alpha".into(), sample_entry("trader")),
                ("beta".into(), sample_entry("trader")),
            ]
            .into(),
            ["traders".into()].into(),
        )
        .unwrap();

        assert_eq!(topology.agents().len(), 2);
        assert_eq!(topology.roles().len(), 1);
    }

    #[test]
    fn reject_unknown_role() {
        assert_eq!(
            AgentTopology::try_new(
                Default::default(),
                [("alpha".into(), sample_entry("missing"))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::UnknownRole {
                agent: "alpha".into(),
                role: "missing".into(),
            },
        );
    }

    #[test]
    fn reject_unknown_chat_group() {
        assert_eq!(
            AgentTopology::try_new(
                [("trader".into(), sample_role("Trade.", &["missing"], &[]))].into(),
                Default::default(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::UnknownChatGroup {
                role: "trader".into(),
                chat_group: "missing".into(),
            },
        );
    }

    #[test]
    fn reject_unknown_tool() {
        assert_eq!(
            AgentTopology::try_new(
                [("trader".into(), sample_role("Trade.", &[], &["bogus_tool"]),)].into(),
                Default::default(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::UnknownTool {
                role: "trader".into(),
                tool: "bogus_tool".into(),
            },
        );
    }

    #[test]
    fn allow_orphan_roles_and_chat_groups() {
        let topology = AgentTopology::try_new(
            [
                (
                    "trader".into(),
                    sample_role("Trade.", &["traders"], &["sleep_command"]),
                ),
                (
                    "analyst".into(),
                    sample_role("Analyze.", &["analysts"], &["sleep_command"]),
                ),
            ]
            .into(),
            [("alpha".into(), sample_entry("trader"))].into(),
            ["traders".into(), "analysts".into()].into(),
        )
        .unwrap();

        assert_eq!(topology.roles().len(), 2);
        assert_eq!(topology.chat_groups().len(), 2);
    }

    #[test]
    fn resolve_agent_role() {
        let topology = sample_topology();
        let role = topology
            .roles()
            .get(topology.agents().get("alpha").unwrap().role())
            .unwrap();

        assert_eq!(role.prompt(), "Trade.");
        assert_eq!(role.chat_groups(), &["traders".into()].into());
        assert_eq!(role.tools(), &["sleep_command".into()].into());
    }

    #[test]
    fn resolve_unknown_agent_as_none() {
        let topology = sample_topology();

        assert!(topology.agents().get("missing").is_none());
    }

    #[test]
    fn parse_from_toml() {
        let topology: AgentTopology = r#"
            chat_groups = ["traders"]

            [roles.trader]
            prompt = "Trade."
            chat_groups = ["traders"]
            tools = ["sleep_command"]

            [agents.alpha]
            role = "trader"
        "#
        .parse()
        .unwrap();

        let role = topology
            .roles()
            .get(topology.agents().get("alpha").unwrap().role())
            .unwrap();

        assert_eq!(role.prompt(), "Trade.");
        assert_eq!(role.chat_groups(), &["traders".into()].into());
        assert_eq!(role.tools(), &["sleep_command".into()].into());
    }

    #[test]
    fn parse_with_multiple_agents_from_toml() {
        let topology: AgentTopology = r#"
            chat_groups = ["traders", "analysts"]

            [roles.trader]
            prompt = "Trade."
            chat_groups = ["traders"]
            tools = ["sleep_command"]

            [roles.analyst]
            prompt = "Analyze."
            chat_groups = ["traders", "analysts"]
            tools = ["sleep_command"]

            [agents.alpha]
            role = "trader"

            [agents.beta]
            role = "analyst"
        "#
        .parse()
        .unwrap();

        assert_eq!(topology.agents().len(), 2);
        assert_eq!(
            topology
                .roles()
                .get(topology.agents().get("alpha").unwrap().role())
                .unwrap()
                .prompt(),
            "Trade.",
        );
        assert_eq!(
            topology
                .roles()
                .get(topology.agents().get("beta").unwrap().role())
                .unwrap()
                .prompt(),
            "Analyze.",
        );
    }

    #[test]
    fn parse_day_trade_config() {
        let topology = include_str!("../config/day-trade.toml")
            .parse::<AgentTopology>()
            .unwrap();

        assert_eq!(
            topology.agents().keys().collect::<Vec<_>>(),
            [
                "manager", "trader_1", "trader_2", "trader_3", "trader_4", "trader_5"
            ],
        );
    }

    #[test]
    fn reject_unknown_role_from_toml() {
        assert_eq!(
            r#"
                roles = {}
                chat_groups = []

                [agents.alpha]
                role = "missing"
            "#
            .parse::<AgentTopology>()
            .unwrap_err(),
            AgentTopologyError::UnknownRole {
                agent: "alpha".into(),
                role: "missing".into(),
            },
        );
    }

    #[test]
    fn reject_unknown_chat_group_from_toml() {
        assert_eq!(
            r#"
                agents = {}
                chat_groups = []

                [roles.trader]
                prompt = "Trade."
                chat_groups = ["missing"]
                tools = []
            "#
            .parse::<AgentTopology>()
            .unwrap_err(),
            AgentTopologyError::UnknownChatGroup {
                role: "trader".into(),
                chat_group: "missing".into(),
            },
        );
    }

    #[test]
    fn reject_invalid_toml() {
        assert!(matches!(
            "not toml".parse::<AgentTopology>().unwrap_err(),
            AgentTopologyError::Parse(_),
        ));
    }

    #[test]
    fn reject_invalid_role_name() {
        assert_eq!(
            AgentTopology::try_new(
                [("bad name".into(), sample_role("Trade.", &[], &[]))].into(),
                Default::default(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidRoleName("bad name".into()),
        );
    }

    #[test]
    fn reject_invalid_agent_name() {
        assert_eq!(
            AgentTopology::try_new(
                [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
                [("bad name".into(), sample_entry("trader"))].into(),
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
                [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
                [("alpha".into(), sample_entry("trader"))].into(),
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
                [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
                [("alpha`bob".into(), sample_entry("trader"))].into(),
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
                [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
                [("alpha\nbeta".into(), sample_entry("trader"))].into(),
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
                [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
                [(String::new(), sample_entry("trader"))].into(),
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
                [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
                [("1alpha".into(), sample_entry("trader"))].into(),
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
                [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
                [(name.clone(), sample_entry("trader"))].into(),
                Default::default(),
            )
            .unwrap_err(),
            AgentTopologyError::InvalidAgentName(rejected) if rejected == name,
        ));
    }

    #[test]
    fn accept_agent_name_with_hyphen_and_underscore() {
        AgentTopology::try_new(
            [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
            [("macro-trader_v2".into(), sample_entry("trader"))].into(),
            Default::default(),
        )
        .unwrap();
    }

    #[test]
    fn accept_agent_name_at_length_limit() {
        let name = "a".repeat(MAX_NAME_LENGTH);

        AgentTopology::try_new(
            [("trader".into(), sample_role("Trade.", &[], &[]))].into(),
            [(name.clone(), sample_entry("trader"))].into(),
            Default::default(),
        )
        .unwrap();
    }

    #[test]
    fn reject_unknown_top_level_field() {
        assert!(
            r#"
                roles = {}
                agents = {}
                chat_groups = []
                extra = "x"
            "#
            .parse::<AgentTopology>()
            .is_err(),
        );
    }
}
