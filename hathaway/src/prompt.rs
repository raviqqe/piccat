//! The system prompt for the AI trading model.

use core::time::Duration;
use rust_decimal::Decimal;

const PROMPT: &str = include_str!("./prompt.md");

/// Builds the system prompt with the given risk management parameters.
pub fn build_system_prompt(
    max_position_size: Decimal,
    min_cash_reserve: Decimal,
    min_cycle_interval: Duration,
    min_rationale_length: usize,
    min_risk_assessment_length: usize,
) -> String {
    PROMPT
        .replace("_MAX_POSITION_SIZE_", &format!("{max_position_size}%"))
        .replace("_MIN_CASH_RESERVE_", &format!("{min_cash_reserve}%"))
        .replace(
            "_MIN_CYCLE_INTERVAL_",
            &format!("{} seconds", min_cycle_interval.as_secs_f64()),
        )
        .replace("_MIN_RATIONALE_LENGTH_", &min_rationale_length.to_string())
        .replace(
            "_MIN_RISK_ASSESSMENT_LENGTH_",
            &min_risk_assessment_length.to_string(),
        )
        .trim()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_snapshot;
    use regex::Regex;

    #[test]
    fn leave_no_placeholders() {
        let prompt = build_system_prompt(
            Decimal::new(5, 0),
            Decimal::new(5, 0),
            Duration::from_secs(60),
            50,
            50,
        );

        let pattern = Regex::new(r"_[A-Z][A-Z_]+_").unwrap();

        assert!(!pattern.is_match(&prompt));
    }

    #[test]
    fn build_prompt() {
        assert_snapshot!(build_system_prompt(
            Decimal::new(5, 0),
            Decimal::new(5, 0),
            Duration::from_secs(60),
            50,
            50,
        ));
    }
}
