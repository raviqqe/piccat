//! Prompts for the AI trading model.

use crate::Currency;
use alloc::collections::BTreeSet;
use rust_decimal::Decimal;

const MAIN_PROMPT: &str = include_str!("./prompt/main.md");
const RESTRICTION_PROMPT: &str = include_str!("./prompt/restriction.md");
const TOOL_PROMPT: &str = include_str!("./prompt/tool.md");
const COMPLIANCE_PROMPT: &str = include_str!("./prompt/compliance.md");

/// Builds the system prompt with the given risk management parameters and
/// allowed currencies.
///
/// The maximum position size and minimum cash reserve are expressed as ratios
/// in `[0, 1]` and rendered as percentages in the prompt.
pub fn build_system_prompt(
    currencies: &BTreeSet<Currency>,
    max_position_size: Decimal,
    min_cash_reserve: Decimal,
    min_rationale_length: usize,
) -> String {
    let max_position_size = format!(
        "{}%",
        (max_position_size * Decimal::ONE_HUNDRED).normalize()
    );

    [
        &MAIN_PROMPT.replace("_MAX_POSITION_SIZE_", &max_position_size),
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
            .replace("_MAX_POSITION_SIZE_", &max_position_size)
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
            &sample_currencies(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            50,
        ));
    }
}
