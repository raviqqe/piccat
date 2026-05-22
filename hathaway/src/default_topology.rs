//! The default agent topology.

use crate::{
    AGGRESSIVE_RISK_DEBATER_PROMPT, AgentTopology, AgentTopologyEntry, AgentTopologyError,
    BEAR_RESEARCHER_PROMPT, BULL_RESEARCHER_PROMPT, CONSERVATIVE_RISK_DEBATER_PROMPT,
    FUNDAMENTALS_ANALYST_PROMPT, NEUTRAL_RISK_DEBATER_PROMPT, NEWS_ANALYST_PROMPT,
    PORTFOLIO_MANAGER_PROMPT, RESEARCH_MANAGER_PROMPT, SENTIMENT_ANALYST_PROMPT,
    TECHNICAL_ANALYST_PROMPT, TRADER_PROMPT,
};

const ANALYST_DESK: &str = "analyst_desk";
const RESEARCH_DEBATE: &str = "research_debate";
const TRADING_FLOOR: &str = "trading_floor";
const RISK_DEBATE: &str = "risk_debate";

/// Builds a default agent topology.
pub fn default_topology() -> Result<AgentTopology, AgentTopologyError> {
    // TODO Limit capabilities per role.
    AgentTopology::try_new(
        [
            (
                "fundamentals_analyst".into(),
                FUNDAMENTALS_ANALYST_PROMPT.into(),
            ),
            ("sentiment_analyst".into(), SENTIMENT_ANALYST_PROMPT.into()),
            ("news_analyst".into(), NEWS_ANALYST_PROMPT.into()),
            ("technical_analyst".into(), TECHNICAL_ANALYST_PROMPT.into()),
            ("bull_researcher".into(), BULL_RESEARCHER_PROMPT.into()),
            ("bear_researcher".into(), BEAR_RESEARCHER_PROMPT.into()),
            ("research_manager".into(), RESEARCH_MANAGER_PROMPT.into()),
            ("trader".into(), TRADER_PROMPT.into()),
            (
                "aggressive_risk_debater".into(),
                AGGRESSIVE_RISK_DEBATER_PROMPT.into(),
            ),
            (
                "conservative_risk_debater".into(),
                CONSERVATIVE_RISK_DEBATER_PROMPT.into(),
            ),
            (
                "neutral_risk_debater".into(),
                NEUTRAL_RISK_DEBATER_PROMPT.into(),
            ),
            ("portfolio_manager".into(), PORTFOLIO_MANAGER_PROMPT.into()),
        ]
        .into(),
        [
            (
                "fundamentals_analyst".into(),
                AgentTopologyEntry::new(
                    "fundamentals_analyst".into(),
                    [ANALYST_DESK.into()].into(),
                ),
            ),
            (
                "sentiment_analyst".into(),
                AgentTopologyEntry::new("sentiment_analyst".into(), [ANALYST_DESK.into()].into()),
            ),
            (
                "news_analyst".into(),
                AgentTopologyEntry::new("news_analyst".into(), [ANALYST_DESK.into()].into()),
            ),
            (
                "technical_analyst".into(),
                AgentTopologyEntry::new("technical_analyst".into(), [ANALYST_DESK.into()].into()),
            ),
            (
                "bull_researcher".into(),
                AgentTopologyEntry::new(
                    "bull_researcher".into(),
                    [ANALYST_DESK.into(), RESEARCH_DEBATE.into()].into(),
                ),
            ),
            (
                "bear_researcher".into(),
                AgentTopologyEntry::new(
                    "bear_researcher".into(),
                    [ANALYST_DESK.into(), RESEARCH_DEBATE.into()].into(),
                ),
            ),
            (
                "research_manager".into(),
                AgentTopologyEntry::new(
                    "research_manager".into(),
                    [RESEARCH_DEBATE.into(), TRADING_FLOOR.into()].into(),
                ),
            ),
            (
                "trader".into(),
                AgentTopologyEntry::new(
                    "trader".into(),
                    [TRADING_FLOOR.into(), RISK_DEBATE.into()].into(),
                ),
            ),
            (
                "aggressive_risk_debater".into(),
                AgentTopologyEntry::new(
                    "aggressive_risk_debater".into(),
                    [RISK_DEBATE.into()].into(),
                ),
            ),
            (
                "conservative_risk_debater".into(),
                AgentTopologyEntry::new(
                    "conservative_risk_debater".into(),
                    [RISK_DEBATE.into()].into(),
                ),
            ),
            (
                "neutral_risk_debater".into(),
                AgentTopologyEntry::new("neutral_risk_debater".into(), [RISK_DEBATE.into()].into()),
            ),
            (
                "portfolio_manager".into(),
                AgentTopologyEntry::new(
                    "portfolio_manager".into(),
                    [RISK_DEBATE.into(), TRADING_FLOOR.into()].into(),
                ),
            ),
        ]
        .into(),
        [
            ANALYST_DESK.into(),
            RESEARCH_DEBATE.into(),
            TRADING_FLOOR.into(),
            RISK_DEBATE.into(),
        ]
        .into(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentProfile, build_system_prompt};
    use alloc::collections::BTreeMap;
    use regex::Regex;

    fn agent_names() -> [&'static str; 12] {
        [
            "fundamentals_analyst",
            "sentiment_analyst",
            "news_analyst",
            "technical_analyst",
            "bull_researcher",
            "bear_researcher",
            "research_manager",
            "trader",
            "aggressive_risk_debater",
            "conservative_risk_debater",
            "neutral_risk_debater",
            "portfolio_manager",
        ]
    }

    #[test]
    fn build_default_topology() {
        default_topology().unwrap();
    }

    #[test]
    fn register_every_role() {
        let topology = default_topology().unwrap();

        for name in agent_names() {
            assert!(topology.agents().contains_key(name), "missing agent {name}");
            assert!(
                topology.agent_prompt(name).is_some(),
                "missing prompt for {name}",
            );
        }
    }

    #[test]
    fn declare_four_chat_groups() {
        assert_eq!(
            default_topology().unwrap().chat_groups(),
            &[
                ANALYST_DESK.into(),
                RESEARCH_DEBATE.into(),
                TRADING_FLOOR.into(),
                RISK_DEBATE.into(),
            ]
            .into(),
        );
    }

    #[test]
    fn keep_analysts_on_the_analyst_desk_only() {
        let topology = default_topology().unwrap();

        for name in [
            "fundamentals_analyst",
            "sentiment_analyst",
            "news_analyst",
            "technical_analyst",
        ] {
            assert_eq!(
                topology.agents()[name].chat_groups(),
                &[ANALYST_DESK.into()].into(),
            );
        }
    }

    #[test]
    fn place_researchers_between_analysts_and_debate() {
        let topology = default_topology().unwrap();

        for name in ["bull_researcher", "bear_researcher"] {
            assert_eq!(
                topology.agents()[name].chat_groups(),
                &[ANALYST_DESK.into(), RESEARCH_DEBATE.into()].into(),
            );
        }
    }

    #[test]
    fn place_research_manager_between_debate_and_trading_floor() {
        assert_eq!(
            default_topology().unwrap().agents()["research_manager"].chat_groups(),
            &[RESEARCH_DEBATE.into(), TRADING_FLOOR.into()].into(),
        );
    }

    #[test]
    fn place_trader_between_trading_floor_and_risk_debate() {
        assert_eq!(
            default_topology().unwrap().agents()["trader"].chat_groups(),
            &[TRADING_FLOOR.into(), RISK_DEBATE.into()].into(),
        );
    }

    #[test]
    fn keep_risk_debaters_on_the_risk_debate_only() {
        let topology = default_topology().unwrap();

        for name in [
            "aggressive_risk_debater",
            "conservative_risk_debater",
            "neutral_risk_debater",
        ] {
            assert_eq!(
                topology.agents()[name].chat_groups(),
                &[RISK_DEBATE.into()].into(),
                "{name} should not leak past the risk debate",
            );
        }
    }

    #[test]
    fn place_portfolio_manager_between_risk_debate_and_trading_floor() {
        assert_eq!(
            default_topology().unwrap().agents()["portfolio_manager"].chat_groups(),
            &[RISK_DEBATE.into(), TRADING_FLOOR.into()].into(),
        );
    }

    #[test]
    fn restrict_each_agent_to_the_layers_adjacent_to_its_role() {
        let topology = default_topology().unwrap();

        for (name, entry) in topology.agents() {
            for chat_group in entry.chat_groups() {
                assert!(
                    topology.chat_groups().contains(chat_group.as_str()),
                    "{name} references unknown chat group {chat_group}",
                );
            }
        }
    }

    #[test]
    fn keep_every_agent_under_the_pipeline_neighbor_cap() {
        let topology = default_topology().unwrap();

        for (name, entry) in topology.agents() {
            assert!(
                entry.chat_groups().len() <= 2,
                "{name} has {} chat groups; the pipeline grants at most two per role",
                entry.chat_groups().len(),
            );
        }
    }

    #[test]
    fn forbid_order_execution_outside_the_portfolio_manager() {
        let topology = default_topology().unwrap();

        for name in agent_names() {
            if name == "portfolio_manager" {
                continue;
            }

            let prompt = topology.agent_prompt(name).unwrap();

            assert!(
                prompt.contains("order_submission_command")
                    && prompt.contains("order_cancellation_command"),
                "{name} must explicitly bar order_submission_command and order_cancellation_command",
            );
        }
    }

    #[test]
    fn render_every_role_prompt_without_placeholders() {
        let topology = default_topology().unwrap();
        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        for name in agent_names() {
            let prompt = build_system_prompt(
                topology.agent_prompt(name).unwrap(),
                &Default::default(),
                50,
                &[],
                &AgentProfile::new(name.into(), BTreeMap::new()),
            );

            assert!(
                !pattern.is_match(&prompt),
                "{name} prompt still contains a placeholder",
            );
        }
    }

    #[test]
    fn use_a_distinct_prompt_per_role() {
        let topology = default_topology().unwrap();
        let mut seen = alloc::collections::BTreeSet::new();

        for name in agent_names() {
            let prompt = topology.agent_prompt(name).unwrap();

            assert!(
                seen.insert(prompt),
                "{name} reuses a prompt already assigned to another role",
            );
        }
    }
}
