//! Prompts for the AI trading model.

use crate::AgentProfile;
use alloc::collections::BTreeSet;
use pickat_core::Currency;

/// A default prompt.
pub const DEFAULT_PROMPT: &str = include_str!("./prompt/main.md");
/// A fundamentals analyst prompt.
pub const FUNDAMENTALS_ANALYST_PROMPT: &str = include_str!("./prompt/fundamentals_analyst.md");
/// A sentiment analyst prompt.
pub const SENTIMENT_ANALYST_PROMPT: &str = include_str!("./prompt/sentiment_analyst.md");
/// A news analyst prompt.
pub const NEWS_ANALYST_PROMPT: &str = include_str!("./prompt/news_analyst.md");
/// A technical analyst prompt.
pub const TECHNICAL_ANALYST_PROMPT: &str = include_str!("./prompt/technical_analyst.md");
/// A bull researcher prompt.
pub const BULL_RESEARCHER_PROMPT: &str = include_str!("./prompt/bull_researcher.md");
/// A bear researcher prompt.
pub const BEAR_RESEARCHER_PROMPT: &str = include_str!("./prompt/bear_researcher.md");
/// A research manager prompt.
pub const RESEARCH_MANAGER_PROMPT: &str = include_str!("./prompt/research_manager.md");
/// A trader prompt.
pub const TRADER_PROMPT: &str = include_str!("./prompt/trader.md");
/// An aggressive risk debater prompt.
pub const AGGRESSIVE_RISK_DEBATER_PROMPT: &str =
    include_str!("./prompt/aggressive_risk_debater.md");
/// A conservative risk debater prompt.
pub const CONSERVATIVE_RISK_DEBATER_PROMPT: &str =
    include_str!("./prompt/conservative_risk_debater.md");
/// A neutral risk debater prompt.
pub const NEUTRAL_RISK_DEBATER_PROMPT: &str = include_str!("./prompt/neutral_risk_debater.md");
/// A portfolio manager prompt.
pub const PORTFOLIO_MANAGER_PROMPT: &str = include_str!("./prompt/portfolio_manager.md");

const GENERAL_PROMPT: &str = include_str!("./prompt/general.md");
const PROFILE_PROMPT: &str = include_str!("./prompt/profile.md");
const TOOL_PROMPT: &str = include_str!("./prompt/tool.md");
const COMPLIANCE_PROMPT: &str = include_str!("./prompt/compliance.md");
const EMPTY_CHAT_GROUP_LIST: &str =
    "You are not a member of any chat group; do not call the chat tools.";

/// Builds a system prompt.
pub fn build_system_prompt(
    prompt: &str,
    currencies: &BTreeSet<Currency>,
    min_rationale_length: usize,
    profile: &AgentProfile,
) -> String {
    [
        prompt.into(),
        format_profile(profile),
        GENERAL_PROMPT.replace(
            "_CURRENCY_LIST_",
            &currencies
                .iter()
                .map(|currency| format!("- {currency}"))
                .collect::<Vec<_>>()
                .join("\n"),
        ),
        TOOL_PROMPT.replace("_MIN_RATIONALE_LENGTH_", &min_rationale_length.to_string()),
        COMPLIANCE_PROMPT.into(),
    ]
    .join("\n")
}

fn format_profile(profile: &AgentProfile) -> String {
    PROFILE_PROMPT
        .replace("_AGENT_NAME_", profile.name())
        .replace("_CHAT_GROUP_LIST_", &format_chat_groups(profile))
}

fn format_chat_groups(profile: &AgentProfile) -> String {
    if profile.chat_groups().is_empty() {
        return EMPTY_CHAT_GROUP_LIST.into();
    }

    profile
        .chat_groups()
        .iter()
        .map(|(name, id)| format!("- `{name}` (UUID: `{id}`)"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool::tools;
    use alloc::collections::BTreeMap;
    use insta::assert_snapshot;
    use regex::Regex;
    use uuid::Uuid;

    fn sample_currencies() -> BTreeSet<Currency> {
        [Currency::Usd, Currency::Jpy].into()
    }

    fn sample_profile(chat_groups: BTreeMap<String, Uuid>) -> AgentProfile {
        AgentProfile::new("alpha".into(), chat_groups)
    }

    fn empty_profile() -> AgentProfile {
        sample_profile(BTreeMap::new())
    }

    #[test]
    fn leave_no_placeholders_in_default_prompt() {
        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        assert!(!pattern.is_match(DEFAULT_PROMPT));
    }

    #[test]
    fn leave_no_placeholders() {
        let prompt = build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            50,
            &sample_profile([("traders".into(), Uuid::nil())].into()),
        );

        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        assert!(!pattern.is_match(&prompt));
    }

    #[test]
    fn build_prompt() {
        assert_snapshot!(build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            50,
            &empty_profile(),
        ));
    }

    #[test]
    fn build_prompt_with_custom_prompt() {
        let prompt = build_system_prompt(
            "You are a custom trading agent.",
            &sample_currencies(),
            50,
            &empty_profile(),
        );

        assert!(prompt.starts_with("You are a custom trading agent."));
    }

    #[test]
    fn mention_every_registered_tool() {
        let prompt =
            build_system_prompt(DEFAULT_PROMPT, &sample_currencies(), 50, &empty_profile());

        for tool in tools() {
            assert!(
                prompt.contains(tool.name()),
                "tool `{}` is missing from the system prompt",
                tool.name(),
            );
        }
    }

    #[test]
    fn render_profile_section() {
        let group_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let profile = sample_profile([("traders".into(), group_id)].into());

        let prompt = build_system_prompt(DEFAULT_PROMPT, &sample_currencies(), 50, &profile);

        assert!(prompt.contains("## Profile"));
        assert!(prompt.contains("Your name is `alpha`"));
        assert!(prompt.contains("- `traders` (UUID: `00000000-0000-0000-0000-000000000001`)"));
    }

    #[test]
    fn render_chat_groups_in_name_order() {
        let prompt = build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            50,
            &sample_profile(
                [
                    ("traders".into(), Uuid::nil()),
                    ("analysts".into(), Uuid::nil()),
                ]
                .into(),
            ),
        );

        let analysts = prompt.find("`analysts`").unwrap();
        let traders = prompt.find("`traders`").unwrap();

        assert!(analysts < traders);
    }

    #[test]
    fn render_empty_chat_group_message_when_none_joined() {
        let prompt =
            build_system_prompt(DEFAULT_PROMPT, &sample_currencies(), 50, &empty_profile());

        assert!(prompt.contains(EMPTY_CHAT_GROUP_LIST));
    }

    #[test]
    fn place_profile_after_custom_prompt() {
        let prompt = build_system_prompt(
            "You are a custom trading agent.",
            &sample_currencies(),
            50,
            &empty_profile(),
        );

        let custom = prompt.find("You are a custom trading agent.").unwrap();
        let profile_marker = prompt.find("## Profile").unwrap();
        let general = prompt.find("## General").unwrap();

        assert!(custom < profile_marker);
        assert!(profile_marker < general);
    }
}
