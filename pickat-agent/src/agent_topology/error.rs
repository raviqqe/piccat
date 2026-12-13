//! An agent topology error.

use thiserror::Error;

/// An agent topology error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum AgentTopologyError {
    /// An invalid agent name.
    #[error("invalid agent name: {0}")]
    InvalidAgentName(String),
    /// An invalid chat group name.
    #[error("invalid chat group name: {0}")]
    InvalidChatGroupName(String),
    /// An invalid role name.
    #[error("invalid role name: {0}")]
    InvalidRoleName(String),
    /// A TOML parse failure.
    #[error("{0}")]
    Parse(String),
    /// An unknown chat group.
    #[error("unknown chat group {chat_group} for role {role}")]
    UnknownChatGroup {
        /// A role name.
        role: String,
        /// A chat group name.
        chat_group: String,
    },
    /// An unknown role.
    #[error("unknown role {role} for agent {agent}")]
    UnknownRole {
        /// An agent name.
        agent: String,
        /// A role name.
        role: String,
    },
    /// An unknown tool.
    #[error("unknown tool {tool} for role {role}")]
    UnknownTool {
        /// A role name.
        role: String,
        /// A tool name.
        tool: String,
    },
}

impl From<toml::de::Error> for AgentTopologyError {
    fn from(error: toml::de::Error) -> Self {
        Self::Parse(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_invalid_agent_name() {
        assert_eq!(
            AgentTopologyError::InvalidAgentName("bad name".into()).to_string(),
            "invalid agent name: bad name",
        );
    }

    #[test]
    fn display_invalid_chat_group_name() {
        assert_eq!(
            AgentTopologyError::InvalidChatGroupName("bad name".into()).to_string(),
            "invalid chat group name: bad name",
        );
    }

    #[test]
    fn display_invalid_role_name() {
        assert_eq!(
            AgentTopologyError::InvalidRoleName("bad name".into()).to_string(),
            "invalid role name: bad name",
        );
    }

    #[test]
    fn display_parse_error() {
        assert_eq!(
            AgentTopologyError::Parse("invalid syntax".into()).to_string(),
            "invalid syntax",
        );
    }

    #[test]
    fn display_unknown_chat_group() {
        assert_eq!(
            AgentTopologyError::UnknownChatGroup {
                role: "trader".into(),
                chat_group: "traders".into(),
            }
            .to_string(),
            "unknown chat group traders for role trader",
        );
    }

    #[test]
    fn display_unknown_role() {
        assert_eq!(
            AgentTopologyError::UnknownRole {
                agent: "alpha".into(),
                role: "trader".into(),
            }
            .to_string(),
            "unknown role trader for agent alpha",
        );
    }

    #[test]
    fn display_unknown_tool() {
        assert_eq!(
            AgentTopologyError::UnknownTool {
                role: "trader".into(),
                tool: "portfolio_query".into(),
            }
            .to_string(),
            "unknown tool portfolio_query for role trader",
        );
    }

    #[test]
    fn convert_serde_error() {
        let error: AgentTopologyError = toml::from_str::<Vec<u32>>("not toml").unwrap_err().into();

        assert!(matches!(error, AgentTopologyError::Parse(_)));
    }
}
