//! Prompts for the AI trading model.

mod config;

pub use self::config::PromptConfig;
use rust_decimal::Decimal;

/// A default prompt.
pub const DEFAULT_PROMPT: &str = include_str!("./prompt/main.md");
const RESTRICTION_PROMPT: &str = include_str!("./prompt/restriction.md");
const TOOL_PROMPT: &str = include_str!("./prompt/tool.md");
const COMPLIANCE_PROMPT: &str = include_str!("./prompt/compliance.md");

/// Builds a system prompt.
pub fn build_system_prompt(prompt: &str, config: &PromptConfig) -> String {
    [
        prompt,
        &TOOL_PROMPT.replace(
            "_MIN_RATIONALE_LENGTH_",
            &config.min_rationale_length().to_string(),
        ),
        &RESTRICTION_PROMPT
            .replace(
                "_CURRENCY_LIST_",
                &config
                    .currencies()
                    .iter()
                    .map(|currency| format!("- {currency}"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            )
            .replace(
                "_MAX_POSITION_SIZE_",
                &format_percentage(config.max_position_size()),
            )
            .replace(
                "_MIN_CASH_RESERVE_",
                &format_percentage(config.min_cash_reserve()),
            )
            .replace(
                "_MAX_SECTOR_CONCENTRATION_",
                &format_percentage(config.max_sector_concentration()),
            )
            .replace(
                "_MIN_CORE_POSITIONS_",
                &config.min_core_positions().to_string(),
            )
            .replace(
                "_LOSS_REDUCTION_THRESHOLD_",
                &format_percentage(config.loss_reduction_threshold()),
            )
            .replace(
                "_LOSS_EXIT_THRESHOLD_",
                &format_percentage(config.loss_exit_threshold()),
            )
            .replace(
                "_PROFIT_TAKING_THRESHOLD_",
                &format_percentage(config.profit_taking_threshold()),
            )
            .replace(
                "_MIN_DAILY_VOLUME_",
                &format_thousands(config.min_daily_volume()),
            ),
        COMPLIANCE_PROMPT,
    ]
    .join("\n")
}

fn format_percentage(ratio: Decimal) -> String {
    format!("{}%", (ratio * Decimal::ONE_HUNDRED).normalize())
}

fn format_thousands(number: u64) -> String {
    number
        .to_string()
        .as_bytes()
        .rchunks(3)
        .rev()
        .map(|chunk| str::from_utf8(chunk).expect("decimal digits are valid UTF-8"))
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Currency;
    use insta::assert_snapshot;
    use regex::Regex;

    fn sample_config() -> PromptConfig {
        PromptConfig::new(
            [Currency::Usd, Currency::Jpy].into(),
            50,
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            Decimal::new(25, 2),
            10,
            Decimal::new(15, 2),
            Decimal::new(25, 2),
            Decimal::new(50, 2),
            100_000,
        )
    }

    #[test]
    fn leave_no_placeholders() {
        let prompt = build_system_prompt(DEFAULT_PROMPT, &sample_config());

        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        assert!(!pattern.is_match(&prompt));
    }

    #[test]
    fn build_prompt() {
        assert_snapshot!(build_system_prompt(DEFAULT_PROMPT, &sample_config()));
    }

    #[test]
    fn build_prompt_with_custom_prompt() {
        let prompt = build_system_prompt("You are a custom trading agent.", &sample_config());

        assert!(prompt.starts_with("You are a custom trading agent."));
    }

    mod format_percentage {
        use super::*;

        #[test]
        fn format_whole_percentage() {
            assert_eq!(format_percentage(Decimal::new(5, 2)), "5%");
        }

        #[test]
        fn format_fractional_percentage() {
            assert_eq!(format_percentage(Decimal::new(125, 4)), "1.25%");
        }

        #[test]
        fn format_zero() {
            assert_eq!(format_percentage(Decimal::ZERO), "0%");
        }

        #[test]
        fn format_full_ratio() {
            assert_eq!(format_percentage(Decimal::ONE), "100%");
        }
    }

    mod format_thousands {
        use super::*;

        #[test]
        fn format_single_digit() {
            assert_eq!(format_thousands(7), "7");
        }

        #[test]
        fn format_three_digits() {
            assert_eq!(format_thousands(123), "123");
        }

        #[test]
        fn format_four_digits() {
            assert_eq!(format_thousands(1_234), "1,234");
        }

        #[test]
        fn format_six_digits() {
            assert_eq!(format_thousands(100_000), "100,000");
        }

        #[test]
        fn format_seven_digits() {
            assert_eq!(format_thousands(1_234_567), "1,234,567");
        }

        #[test]
        fn format_zero() {
            assert_eq!(format_thousands(0), "0");
        }
    }
}
