//! An agent topology error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// An agent topology error.
#[derive(Debug, Eq, PartialEq)]
pub enum AgentTopologyError {
    /// An invalid agent name.
    InvalidAgentName(String),
    /// An invalid chat group name.
    InvalidChatGroupName(String),
    /// An invalid role name.
    InvalidRoleName(String),
    /// A JSON parse failure.
    Parse(String),
    /// An unknown chat group.
    UnknownChatGroup {
        /// A role name.
        role: String,
        /// A chat group name.
        chat_group: String,
    },
    /// An unknown role.
    UnknownRole {
        /// An agent name.
        agent: String,
        /// A role name.
        role: String,
    },
    /// An unknown tool.
    UnknownTool {
        /// A role name.
        role: String,
        /// A tool name.
        tool: String,
    },
}

impl Display for AgentTopologyError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::InvalidAgentName(name) => write!(formatter, "invalid agent name: {name}"),
            Self::InvalidChatGroupName(name) => {
                write!(formatter, "invalid chat group name: {name}")
            }
            Self::InvalidRoleName(name) => write!(formatter, "invalid role name: {name}"),
            Self::Parse(message) => write!(formatter, "{message}"),
            Self::UnknownChatGroup { role, chat_group } => {
                write!(formatter, "unknown chat group {chat_group} for role {role}")
            }
            Self::UnknownRole { agent, role } => {
                write!(formatter, "unknown role {role} for agent {agent}")
            }
            Self::UnknownTool { role, tool } => {
                write!(formatter, "unknown tool {tool} for role {role}")
            }
        }
    }
}

impl Error for AgentTopologyError {}

impl From<serde_json::Error> for AgentTopologyError {
    fn from(error: serde_json::Error) -> Self {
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
        let error: AgentTopologyError = serde_json::from_str::<Vec<u32>>("not json")
            .unwrap_err()
            .into();

        assert!(matches!(error, AgentTopologyError::Parse(_)));
    }
}
