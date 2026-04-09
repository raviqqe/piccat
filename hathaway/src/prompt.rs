//! Prompts for the AI trading model.

use crate::Currency;
use alloc::collections::BTreeSet;
use rust_decimal::Decimal;

const PROMPT: &str = include_str!("./prompt.md");

/// Builds the system prompt with the given risk management parameters and
/// symbol list.
///
/// The maximum position size and minimum cash reserve are expressed as ratios
/// in `[0, 1]` and rendered as percentages in the prompt.
pub fn build_system_prompt(
    symbols: &[String],
    currencies: &BTreeSet<Currency>,
    max_position_size: Decimal,
    min_cash_reserve: Decimal,
    min_rationale_length: usize,
) -> String {
    PROMPT
        .replace(
            "_CONTRACT_LIST_",
            &symbols
                .iter()
                .map(|symbol| format!("- {symbol}"))
                .collect::<Vec<_>>()
                .join("\n"),
        )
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
        )
        .replace("_MIN_RATIONALE_LENGTH_", &min_rationale_length.to_string())
        .trim()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_snapshot;
    use regex::Regex;

    fn sample_symbols() -> Vec<String> {
        vec!["AAPL".into(), "MSFT".into()]
    }

    fn sample_currencies() -> BTreeSet<Currency> {
        [Currency::Usd, Currency::Jpy].into()
    }

    #[test]
    fn leave_no_placeholders() {
        let prompt = build_system_prompt(
            &sample_symbols(),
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
            &sample_symbols(),
            &sample_currencies(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            50,
        ));
    }

    #[test]
    fn embed_symbol_list() {
        let prompt = build_system_prompt(
            &sample_symbols(),
            &sample_currencies(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            50,
        );

        assert!(prompt.contains("- AAPL"));
        assert!(prompt.contains("- MSFT"));
    }
}
