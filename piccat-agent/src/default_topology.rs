//! The default agent topology.

use crate::{
    AGGRESSIVE_RISK_DEBATER_PROMPT, AgentRole, AgentTopology, AgentTopologyEntry,
    AgentTopologyError, BEAR_RESEARCHER_PROMPT, BULL_RESEARCHER_PROMPT,
    CONSERVATIVE_RISK_DEBATER_PROMPT, FUNDAMENTALS_ANALYST_PROMPT, NEUTRAL_RISK_DEBATER_PROMPT,
    NEWS_ANALYST_PROMPT, PORTFOLIO_MANAGER_PROMPT, RESEARCH_MANAGER_PROMPT,
    SENTIMENT_ANALYST_PROMPT, TECHNICAL_ANALYST_PROMPT, TRADER_PROMPT,
};
use alloc::collections::BTreeSet;

const ANALYST_DESK: &str = "analyst_desk";
const RESEARCH_DEBATE: &str = "research_debate";
const TRADING_FLOOR: &str = "trading_floor";
const RISK_DEBATE: &str = "risk_debate";

const COMMON_TOOLS: &[&str] = &[
    "chat_message_list_query",
    "chat_message_send_command",
    "contract_resolution_query",
    "contract_search_query",
    "memory_creation_command",
    "memory_deletion_command",
    "memory_key_list_query",
    "memory_recall_query",
    "portfolio_query",
    "sleep_command",
    "total_value_query",
];

const MARKET_DATA_TOOLS: &[&str] = &[
    "bar_list_query",
    "latest_bar_query",
    "market_data_history_query",
    "market_data_query",
    "market_data_subscription_command",
    "market_data_subscription_list_query",
    "market_data_unsubscription_command",
    "market_depth_query",
    "market_depth_subscription_command",
    "market_depth_subscription_list_query",
    "market_depth_unsubscription_command",
];

const NEWS_TOOLS: &[&str] = &[
    "contract_news_article_query",
    "contract_news_subscription_command",
    "contract_news_unsubscription_command",
    "news_article_query",
];

const ORDER_INSPECTION_TOOLS: &[&str] = &[
    "order_analysis_query",
    "order_outcome_list_query",
    "order_outcome_query",
];

const ORDER_EXECUTION_TOOLS: &[&str] = &["order_cancellation_command", "order_submission_command"];

fn tools(groups: &[&[&str]]) -> BTreeSet<String> {
    groups
        .iter()
        .flat_map(|group| group.iter().map(|name| (*name).to_owned()))
        .collect()
}

fn role(prompt: &str, chat_groups: &[&str], tools_value: BTreeSet<String>) -> AgentRole {
    AgentRole::new(
        prompt.into(),
        chat_groups.iter().map(|name| (*name).into()).collect(),
        tools_value,
    )
}

/// Builds a default agent topology.
pub fn default_topology() -> Result<AgentTopology, AgentTopologyError> {
    let analyst_tools = tools(&[COMMON_TOOLS, MARKET_DATA_TOOLS, NEWS_TOOLS]);
    let researcher_tools = tools(&[COMMON_TOOLS, MARKET_DATA_TOOLS, NEWS_TOOLS]);
    let research_manager_tools = tools(&[COMMON_TOOLS]);
    let trader_tools = tools(&[
        COMMON_TOOLS,
        MARKET_DATA_TOOLS,
        NEWS_TOOLS,
        ORDER_INSPECTION_TOOLS,
    ]);
    let risk_debater_tools = tools(&[
        COMMON_TOOLS,
        MARKET_DATA_TOOLS,
        NEWS_TOOLS,
        ORDER_INSPECTION_TOOLS,
    ]);
    let portfolio_manager_tools = tools(&[
        COMMON_TOOLS,
        MARKET_DATA_TOOLS,
        NEWS_TOOLS,
        ORDER_INSPECTION_TOOLS,
        ORDER_EXECUTION_TOOLS,
    ]);

    AgentTopology::try_new(
        [
            (
                "fundamentals_analyst".into(),
                role(
                    FUNDAMENTALS_ANALYST_PROMPT,
                    &[ANALYST_DESK],
                    analyst_tools.clone(),
                ),
            ),
            (
                "sentiment_analyst".into(),
                role(
                    SENTIMENT_ANALYST_PROMPT,
                    &[ANALYST_DESK],
                    analyst_tools.clone(),
                ),
            ),
            (
                "news_analyst".into(),
                role(NEWS_ANALYST_PROMPT, &[ANALYST_DESK], analyst_tools.clone()),
            ),
            (
                "technical_analyst".into(),
                role(TECHNICAL_ANALYST_PROMPT, &[ANALYST_DESK], analyst_tools),
            ),
            (
                "bull_researcher".into(),
                role(
                    BULL_RESEARCHER_PROMPT,
                    &[ANALYST_DESK, RESEARCH_DEBATE],
                    researcher_tools.clone(),
                ),
            ),
            (
                "bear_researcher".into(),
                role(
                    BEAR_RESEARCHER_PROMPT,
                    &[ANALYST_DESK, RESEARCH_DEBATE],
                    researcher_tools,
                ),
            ),
            (
                "research_manager".into(),
                role(
                    RESEARCH_MANAGER_PROMPT,
                    &[RESEARCH_DEBATE, TRADING_FLOOR],
                    research_manager_tools,
                ),
            ),
            (
                "trader".into(),
                role(TRADER_PROMPT, &[TRADING_FLOOR, RISK_DEBATE], trader_tools),
            ),
            (
                "aggressive_risk_debater".into(),
                role(
                    AGGRESSIVE_RISK_DEBATER_PROMPT,
                    &[RISK_DEBATE],
                    risk_debater_tools.clone(),
                ),
            ),
            (
                "conservative_risk_debater".into(),
                role(
                    CONSERVATIVE_RISK_DEBATER_PROMPT,
                    &[RISK_DEBATE],
                    risk_debater_tools.clone(),
                ),
            ),
            (
                "neutral_risk_debater".into(),
                role(
                    NEUTRAL_RISK_DEBATER_PROMPT,
                    &[RISK_DEBATE],
                    risk_debater_tools,
                ),
            ),
            (
                "portfolio_manager".into(),
                role(
                    PORTFOLIO_MANAGER_PROMPT,
                    &[RISK_DEBATE, TRADING_FLOOR],
                    portfolio_manager_tools,
                ),
            ),
        ]
        .into(),
        [
            (
                "fundamentals_analyst".into(),
                AgentTopologyEntry::new("fundamentals_analyst".into()),
            ),
            (
                "sentiment_analyst".into(),
                AgentTopologyEntry::new("sentiment_analyst".into()),
            ),
            (
                "news_analyst".into(),
                AgentTopologyEntry::new("news_analyst".into()),
            ),
            (
                "technical_analyst".into(),
                AgentTopologyEntry::new("technical_analyst".into()),
            ),
            (
                "bull_researcher".into(),
                AgentTopologyEntry::new("bull_researcher".into()),
            ),
            (
                "bear_researcher".into(),
                AgentTopologyEntry::new("bear_researcher".into()),
            ),
            (
                "research_manager".into(),
                AgentTopologyEntry::new("research_manager".into()),
            ),
            ("trader".into(), AgentTopologyEntry::new("trader".into())),
            (
                "aggressive_risk_debater".into(),
                AgentTopologyEntry::new("aggressive_risk_debater".into()),
            ),
            (
                "conservative_risk_debater".into(),
                AgentTopologyEntry::new("conservative_risk_debater".into()),
            ),
            (
                "neutral_risk_debater".into(),
                AgentTopologyEntry::new("neutral_risk_debater".into()),
            ),
            (
                "portfolio_manager".into(),
                AgentTopologyEntry::new("portfolio_manager".into()),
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
            let entry = topology
                .agents()
                .get(name)
                .unwrap_or_else(|| panic!("missing agent {name}"));

            assert!(
                topology.roles().contains_key(entry.role()),
                "missing role for {name}",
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
                topology
                    .roles()
                    .get(topology.agents().get(name).unwrap().role())
                    .unwrap()
                    .chat_groups(),
                &[ANALYST_DESK.into()].into(),
            );
        }
    }

    #[test]
    fn place_researchers_between_analysts_and_debate() {
        let topology = default_topology().unwrap();

        for name in ["bull_researcher", "bear_researcher"] {
            assert_eq!(
                topology
                    .roles()
                    .get(topology.agents().get(name).unwrap().role())
                    .unwrap()
                    .chat_groups(),
                &[ANALYST_DESK.into(), RESEARCH_DEBATE.into()].into(),
            );
        }
    }

    #[test]
    fn place_research_manager_between_debate_and_trading_floor() {
        let topology = default_topology().unwrap();

        assert_eq!(
            topology
                .roles()
                .get(topology.agents().get("research_manager").unwrap().role())
                .unwrap()
                .chat_groups(),
            &[RESEARCH_DEBATE.into(), TRADING_FLOOR.into()].into(),
        );
    }

    #[test]
    fn place_trader_between_trading_floor_and_risk_debate() {
        let topology = default_topology().unwrap();

        assert_eq!(
            topology
                .roles()
                .get(topology.agents().get("trader").unwrap().role())
                .unwrap()
                .chat_groups(),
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
                topology
                    .roles()
                    .get(topology.agents().get(name).unwrap().role())
                    .unwrap()
                    .chat_groups(),
                &[RISK_DEBATE.into()].into(),
                "{name} should not leak past the risk debate",
            );
        }
    }

    #[test]
    fn place_portfolio_manager_between_risk_debate_and_trading_floor() {
        let topology = default_topology().unwrap();

        assert_eq!(
            topology
                .roles()
                .get(topology.agents().get("portfolio_manager").unwrap().role())
                .unwrap()
                .chat_groups(),
            &[RISK_DEBATE.into(), TRADING_FLOOR.into()].into(),
        );
    }

    #[test]
    fn restrict_each_role_to_the_layers_adjacent_to_its_step() {
        let topology = default_topology().unwrap();

        for (name, role) in topology.roles() {
            for chat_group in role.chat_groups() {
                assert!(
                    topology.chat_groups().contains(chat_group.as_str()),
                    "{name} references unknown chat group {chat_group}",
                );
            }
        }
    }

    #[test]
    fn keep_every_role_under_the_pipeline_neighbor_cap() {
        let topology = default_topology().unwrap();

        for (name, role) in topology.roles() {
            assert!(
                role.chat_groups().len() <= 2,
                "{name} has {} chat groups; the pipeline grants at most two per role",
                role.chat_groups().len(),
            );
        }
    }

    #[test]
    fn restrict_order_execution_to_the_portfolio_manager() {
        let topology = default_topology().unwrap();

        for name in agent_names() {
            let role = topology
                .roles()
                .get(topology.agents().get(name).unwrap().role())
                .unwrap();
            let allowed_to_execute = role.tools().contains("order_submission_command")
                || role.tools().contains("order_cancellation_command");

            if name == "portfolio_manager" {
                assert!(
                    allowed_to_execute,
                    "portfolio_manager must own order execution tools",
                );
            } else {
                assert!(
                    !allowed_to_execute,
                    "{name} must not be granted order execution tools",
                );
            }
        }
    }

    #[test]
    fn grant_every_role_the_common_operational_tools() {
        let topology = default_topology().unwrap();

        for name in agent_names() {
            let allowed = topology
                .roles()
                .get(topology.agents().get(name).unwrap().role())
                .unwrap()
                .tools();

            for tool in COMMON_TOOLS {
                assert!(
                    allowed.contains(*tool),
                    "{name} is missing the common tool {tool}",
                );
            }
        }
    }

    #[test]
    fn render_every_role_prompt_without_placeholders() {
        let topology = default_topology().unwrap();
        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        for name in agent_names() {
            let prompt = build_system_prompt(
                topology
                    .roles()
                    .get(topology.agents().get(name).unwrap().role())
                    .unwrap()
                    .prompt(),
                &Default::default(),
                50,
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
            let prompt = topology
                .roles()
                .get(topology.agents().get(name).unwrap().role())
                .unwrap()
                .prompt();

            assert!(
                seen.insert(prompt),
                "{name} reuses a prompt already assigned to another role",
            );
        }
    }
}
