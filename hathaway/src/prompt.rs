//! Prompts for the AI trading model.

use crate::{Currency, Memory};
use alloc::collections::BTreeSet;

/// A default prompt.
pub const DEFAULT_PROMPT: &str = include_str!("./prompt/main.md");
/// A default sub-agent prompt.
pub const DEFAULT_SUB_AGENT_PROMPT: &str = include_str!("./prompt/sub_agent.md");

const GENERAL_PROMPT: &str = include_str!("./prompt/general.md");
const MEMORY_PROMPT: &str = include_str!("./prompt/memory.md");
const TOOL_PROMPT: &str = include_str!("./prompt/tool.md");
const COMPLIANCE_PROMPT: &str = include_str!("./prompt/compliance.md");
const EMPTY_MEMORY_SNAPSHOT: &str = "_(no memories recorded yet)_";

/// Builds a system prompt.
pub fn build_system_prompt(
    prompt: &str,
    currencies: &BTreeSet<Currency>,
    min_rationale_length: usize,
    memories: &[Memory],
) -> String {
    [
        prompt,
        &GENERAL_PROMPT.replace(
            "_CURRENCY_LIST_",
            &currencies
                .iter()
                .map(|currency| format!("- {currency}"))
                .collect::<Vec<_>>()
                .join("\n"),
        ),
        &MEMORY_PROMPT.replace("_MEMORY_SNAPSHOT_", &format_memory_snapshot(memories)),
        &TOOL_PROMPT.replace("_MIN_RATIONALE_LENGTH_", &min_rationale_length.to_string()),
        COMPLIANCE_PROMPT,
    ]
    .join("\n")
}

fn format_memory_snapshot(memories: &[Memory]) -> String {
    if memories.is_empty() {
        return EMPTY_MEMORY_SNAPSHOT.into();
    }

    memories
        .iter()
        .map(|memory| format!("### `{}`\n\n{}", memory.key(), memory.value()))
        .collect::<Vec<_>>()
        .join("\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool::tools;
    use chrono::DateTime;
    use insta::assert_snapshot;
    use regex::Regex;

    fn sample_currencies() -> BTreeSet<Currency> {
        [Currency::Usd, Currency::Jpy].into()
    }

    fn sample_memory(key: &str, value: &str) -> Memory {
        Memory::restore(
            key.into(),
            value.into(),
            DateTime::parse_from_rfc3339("2026-05-08T12:00:00Z")
                .unwrap()
                .into(),
        )
    }

    #[test]
    fn leave_no_placeholders_in_default_prompt() {
        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        assert!(!pattern.is_match(DEFAULT_PROMPT));
    }

    #[test]
    fn leave_no_placeholders() {
        let prompt = build_system_prompt(DEFAULT_PROMPT, &sample_currencies(), 50, &[]);

        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        assert!(!pattern.is_match(&prompt));
    }

    #[test]
    fn build_prompt() {
        assert_snapshot!(build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            50,
            &[],
        ));
    }

    #[test]
    fn build_prompt_with_custom_prompt() {
        let prompt = build_system_prompt(
            "You are a custom trading agent.",
            &sample_currencies(),
            50,
            &[],
        );

        assert!(prompt.starts_with("You are a custom trading agent."));
    }

    #[test]
    fn mention_every_registered_tool() {
        let prompt = build_system_prompt(DEFAULT_PROMPT, &sample_currencies(), 50, &[]);

        for tool in tools() {
            assert!(
                prompt.contains(tool.name()),
                "tool `{}` is missing from the system prompt",
                tool.name(),
            );
        }
    }

    #[test]
    fn render_memory_snapshot_when_memories_exist() {
        let prompt = build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            50,
            &[sample_memory("earnings_run", "fade by day three")],
        );

        assert!(prompt.contains("### `earnings_run`"));
        assert!(prompt.contains("fade by day three"));
    }

    #[test]
    fn fall_back_to_placeholder_when_no_memories() {
        let prompt = build_system_prompt(DEFAULT_PROMPT, &sample_currencies(), 50, &[]);

        assert!(prompt.contains(EMPTY_MEMORY_SNAPSHOT));
    }

    #[test]
    fn render_each_memory_as_its_own_section() {
        let prompt = build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            50,
            &[
                sample_memory("first", "one"),
                sample_memory("second", "two"),
            ],
        );

        assert!(prompt.contains("### `first`"));
        assert!(prompt.contains("### `second`"));
    }

    #[test]
    fn pass_multiline_value_through_unchanged() {
        let prompt = build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            50,
            &[sample_memory("checklist", "- step one\n- step two")],
        );

        assert!(prompt.contains("- step one\n- step two"));
    }
}
