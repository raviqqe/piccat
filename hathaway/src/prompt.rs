//! Prompts for the AI trading model.

use crate::{
    Contract, Decision, MarketData, Order, OrderFulfillment, OrderSide, OrderSubmission, OrderType,
    Portfolio, Position, TradeAction, TradeDecision,
};
use chrono::DateTime;
use core::{slice, time::Duration};
use rust_decimal::Decimal;
use uuid::Uuid;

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
        .replace("_INPUT_EXAMPLE_", &build_input_example())
        .replace("_OUTPUT_EXAMPLE_", &build_output_example())
        .replace(
            "_MARKET_ORDER_EXAMPLE_",
            &build_order_type_example(OrderType::Market),
        )
        .replace(
            "_LIMIT_ORDER_EXAMPLE_",
            &build_order_type_example(OrderType::Limit {
                price: Decimal::new(15000, 2),
            }),
        )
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

/// Builds a user prompt.
pub fn build_user_prompt(
    contracts: &[Contract],
    portfolio: &Portfolio,
    market_data: &[MarketData],
    concluded_submissions: &[(Order, OrderSubmission)],
) -> String {
    serde_json::json!({
        "contracts": contracts,
        "portfolio": portfolio,
        "market_data": market_data,
        "concluded_submissions": concluded_submissions
            .iter()
            .map(|(order, submission)| serde_json::json!({
                "order": order,
                "result": submission.result(),
            }))
            .collect::<Vec<_>>(),
    })
    .to_string()
}

fn build_order_type_example(order_type: OrderType) -> String {
    serde_json::to_string(&order_type).unwrap()
}

fn build_input_example() -> String {
    let contract = Contract::restore(
        Uuid::parse_str("f47ac10b-58cc-4372-a567-0e02b2c3d479").unwrap(),
        "AAPL".into(),
        "USD".into(),
        "SMART".into(),
    );
    let order = Order::restore(
        Uuid::parse_str("7c9e6679-7425-40de-944b-e07fc1f90ae7").unwrap(),
        contract.id(),
        OrderSide::Buy,
        OrderType::Limit {
            price: Decimal::new(15000, 2),
        },
        Decimal::new(10, 0),
        DateTime::from_timestamp(1_736_949_600, 0).unwrap(),
    );
    let submission = OrderSubmission::new(order.id())
        .with_result(Ok(OrderFulfillment::new(Decimal::new(14998, 2))));

    serde_json::to_string_pretty(
        &serde_json::from_str::<serde_json::Value>(&build_user_prompt(
            slice::from_ref(&contract),
            &Portfolio::new(
                Decimal::new(10_000_000, 2),
                vec![Position::new(
                    contract.id(),
                    Decimal::new(10, 0),
                    Decimal::new(15000, 2),
                )],
            ),
            &[MarketData::new(
                contract.id(),
                DateTime::from_timestamp(1_736_956_800, 0).unwrap(),
            )
            .with_open(Some(Decimal::new(14900, 2)))
            .with_high(Some(Decimal::new(15200, 2)))
            .with_low(Some(Decimal::new(14850, 2)))
            .with_close(Some(Decimal::new(15100, 2)))
            .with_volume(Some(1_000_000))
            .with_bid(Some(Decimal::new(15090, 2)))
            .with_ask(Some(Decimal::new(15110, 2)))],
            &[(order, submission)],
        ))
        .unwrap(),
    )
    .unwrap()
}

fn build_output_example() -> String {
    let mut value = serde_json::to_value(Decision::new(
        TradeDecision::new(
            vec![TradeAction::new(
                Order::restore(
                    Uuid::parse_str("a1b2c3d4-e5f6-4789-abcd-ef0123456789").unwrap(),
                    Uuid::parse_str("f47ac10b-58cc-4372-a567-0e02b2c3d479").unwrap(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(15000, 2),
                    },
                    Decimal::new(10, 0),
                    DateTime::from_timestamp(1_736_949_600, 0).unwrap(),
                ),
                "Your detailed reasoning here".into(),
                Decimal::new(85, 2),
            )],
            "Your overall market assessment".into(),
            "Portfolio-level risk evaluation".into(),
        ),
        Duration::from_secs(300),
    ))
    .unwrap();

    for action in value["actions"].as_array_mut().unwrap() {
        let order = action.get_mut("order").unwrap().as_object_mut().unwrap();

        order.remove("id");
        order.remove("created_at");
    }

    serde_json::to_string_pretty(&value).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::slice;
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

    #[test]
    fn build_user_prompt_with_market_data() {
        let contract = Contract::new("AAPL".into(), "USD".into(), "SMART".into());

        let prompt = build_user_prompt(
            slice::from_ref(&contract),
            &Portfolio::new(
                Decimal::new(1_000_000, 2),
                vec![Position::new(
                    contract.id(),
                    Decimal::new(10, 0),
                    Decimal::new(15000, 2),
                )],
            ),
            &[MarketData::new(
                contract.id(),
                DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                    .unwrap()
                    .into(),
            )
            .with_open(Some(Decimal::new(14900, 2)))
            .with_high(Some(Decimal::new(15200, 2)))
            .with_low(Some(Decimal::new(14850, 2)))
            .with_close(Some(Decimal::new(15100, 2)))
            .with_volume(Some(1_000_000))],
            &[],
        );

        assert!(prompt.contains("AAPL"));
        assert!(prompt.contains("contracts"));
        assert!(prompt.contains("portfolio"));
        assert!(prompt.contains("market_data"));
        assert!(prompt.contains("concluded_submissions"));
    }

    #[test]
    fn build_user_prompt_with_concluded_submissions() {
        let order = Order::new(
            Uuid::nil(),
            OrderSide::Buy,
            OrderType::Limit {
                price: Decimal::new(15000, 2),
            },
            Decimal::new(10, 0),
        );
        let submission = OrderSubmission::new(order.id())
            .with_result(Ok(OrderFulfillment::new(Decimal::new(15000, 2))));

        let prompt = build_user_prompt(
            &[],
            &Portfolio::new(Decimal::new(1_000_000, 2), vec![]),
            &[],
            &[(order, submission)],
        );

        assert!(prompt.contains("concluded_submissions"));
        assert!(prompt.contains("00000000-0000-0000-0000-000000000000"));
        assert!(prompt.contains("result"));
    }

    #[test]
    fn build_user_prompt_with_empty_inputs() {
        let prompt = build_user_prompt(&[], &Portfolio::new(Decimal::ZERO, vec![]), &[], &[]);

        assert!(prompt.contains("contracts"));
        assert!(prompt.contains("portfolio"));
        assert!(prompt.contains("market_data"));
        assert!(prompt.contains("concluded_submissions"));
    }
}
