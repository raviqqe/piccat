//! Prompts for the AI trading model.

use crate::Currency;
use alloc::collections::BTreeSet;
use rust_decimal::Decimal;

/// A default prompt.
pub const DEFAULT_PROMPT: &str = include_str!("./prompt/main.md");
const RESTRICTION_PROMPT: &str = include_str!("./prompt/restriction.md");
const TOOL_PROMPT: &str = include_str!("./prompt/tool.md");
const COMPLIANCE_PROMPT: &str = include_str!("./prompt/compliance.md");

/// Builds a system prompt.
pub fn build_system_prompt(
    prompt: &str,
    currencies: &BTreeSet<Currency>,
    max_position_size: Decimal,
    min_cash_reserve: Decimal,
    min_rationale_length: usize,
) -> String {
    [
        prompt,
        &TOOL_PROMPT.replace("_MIN_RATIONALE_LENGTH_", &min_rationale_length.to_string()),
        &RESTRICTION_PROMPT
            .replace(
                "_CURRENCY_LIST_",
                &currencies
                    .iter()
                    .map(|currency| format!("- {currency}"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            )
            .replace(
                "_MAX_POSITION_SIZE_",
                &format!(
                    "{}%",
                    (max_position_size * Decimal::ONE_HUNDRED).normalize()
                ),
            )
            .replace(
                "_MIN_CASH_RESERVE_",
                &format!("{}%", (min_cash_reserve * Decimal::ONE_HUNDRED).normalize()),
            ),
        COMPLIANCE_PROMPT,
    ]
    .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_snapshot;
    use regex::Regex;

    fn sample_currencies() -> BTreeSet<Currency> {
        [Currency::Usd, Currency::Jpy].into()
    }

    #[test]
    fn leave_no_placeholders() {
        let prompt = build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            50,
        );

        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        assert!(!pattern.is_match(&prompt));
    }

    #[test]
    fn build_prompt() {
        assert_snapshot!(build_system_prompt(
            DEFAULT_PROMPT,
            &sample_currencies(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            50,
        ));
    }

    #[test]
    fn build_prompt_with_custom_prompt() {
        let prompt = build_system_prompt(
            "You are a custom trading agent.",
            &sample_currencies(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            50,
        );

        assert!(prompt.starts_with("You are a custom trading agent."));
    }
}
