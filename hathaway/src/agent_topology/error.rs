//! An agent topology error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// An agent topology error.
#[derive(Debug, Eq, PartialEq)]
pub enum AgentTopologyError {
    /// An invalid prompt name.
    InvalidPromptName(String),
    /// An invalid agent name.
    InvalidAgentName(String),
    /// An invalid chat group name.
    InvalidChatGroupName(String),
    /// An unknown prompt.
    UnknownPrompt {
        /// An agent name.
        agent: String,
        /// A prompt name.
        prompt: String,
    },
    /// An unknown chat group.
    UnknownChatGroup {
        /// An agent name.
        agent: String,
        /// A chat group name.
        chat_group: String,
    },
    /// A JSON parse failure.
    Parse(String),
}

impl Display for AgentTopologyError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::InvalidPromptName(name) => write!(formatter, "invalid prompt name: {name}"),
            Self::InvalidAgentName(name) => write!(formatter, "invalid agent name: {name}"),
            Self::InvalidChatGroupName(name) => {
                write!(formatter, "invalid chat group name: {name}")
            }
            Self::UnknownPrompt { agent, prompt } => {
                write!(formatter, "unknown prompt {prompt} for agent {agent}")
            }
            Self::UnknownChatGroup { agent, chat_group } => write!(
                formatter,
                "unknown chat group {chat_group} for agent {agent}",
            ),
            Self::Parse(message) => write!(formatter, "{message}"),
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
    fn display_invalid_prompt_name() {
        assert_eq!(
            AgentTopologyError::InvalidPromptName("bad name".into()).to_string(),
            "invalid prompt name: bad name",
        );
    }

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
    fn display_unknown_prompt() {
        assert_eq!(
            AgentTopologyError::UnknownPrompt {
                agent: "alpha".into(),
                prompt: "trader".into(),
            }
            .to_string(),
            "unknown prompt trader for agent alpha",
        );
    }

    #[test]
    fn display_unknown_chat_group() {
        assert_eq!(
            AgentTopologyError::UnknownChatGroup {
                agent: "alpha".into(),
                chat_group: "traders".into(),
            }
            .to_string(),
            "unknown chat group traders for agent alpha",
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
    fn convert_serde_error() {
        let error: AgentTopologyError = serde_json::from_str::<Vec<u32>>("not json")
            .unwrap_err()
            .into();

        assert!(matches!(error, AgentTopologyError::Parse(_)));
    }
}
