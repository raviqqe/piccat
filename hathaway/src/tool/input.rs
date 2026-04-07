//! A tool input.

use crate::{ContractId, OrderValue};
use core::time::Duration;
use schemars::JsonSchema;
use serde::Deserialize;
use uuid::Uuid;

/// A tool input value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolInputValue {
    /// Queries the current portfolio.
    QueryPortfolio,
    /// Queries market data for a contract.
    QueryMarketData(MarketDataInput),
    /// Queries the status of an order.
    QueryOrderStatus(OrderStatusInput),
    /// Submits a trade order.
    SubmitOrder(OrderSubmissionInput),
    /// Sleeps.
    Sleep(SleepInput),
}

impl ToolInputValue {
    /// Returns a name.
    pub const fn name(&self) -> &str {
        match self {
            Self::QueryPortfolio => "query_portfolio",
            Self::QueryMarketData(_) => "query_market_data",
            Self::QueryOrderStatus(_) => "query_order_status",
            Self::SubmitOrder(_) => "submit_order",
            Self::Sleep(_) => "sleep",
        }
    }
}

/// A tool input.
// TODO Consider introducing `ToolCall`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolInput {
    id: String,
    value: ToolInputValue,
}

impl ToolInput {
    /// Creates an input.
    pub const fn new(id: String, value: ToolInputValue) -> Self {
        Self { id, value }
    }

    /// Returns an ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns a value.
    pub const fn value(&self) -> &ToolInputValue {
        &self.value
    }
}

/// A market data input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDataInput {
    /// The contract ID to fetch market data for.
    pub contract_id: ContractId,
}

/// An order status input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderStatusInput {
    /// The UUID of a previously submitted order.
    pub order_id: Uuid,
}

/// An order submission input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderSubmissionInput {
    /// The order to submit.
    pub order: OrderValue,
    /// A 2-4 sentence rationale for this trade.
    pub rationale: String,
}

/// A sleep input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct SleepInput {
    /// The duration to sleep.
    pub duration: Duration,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OrderType;

    #[test]
    fn deserialize_submit_order_market() {
        let input: OrderSubmissionInput = serde_json::from_str(
            r#"{"order": {"contract_id": 1, "side": "buy", "type": "market", "quantity": "10"}, "rationale": "test rationale that is long enough"}"#,
        )
        .unwrap();

        assert_eq!(input.order.contract_id(), ContractId::new(1));
        assert!(matches!(input.order.r#type(), OrderType::Market));
    }

    #[test]
    fn deserialize_submit_order_limit() {
        let input: OrderSubmissionInput = serde_json::from_str(
            r#"{"order": {"contract_id": 1, "side": "sell", "type": {"limit": {"price": "150.00"}}, "quantity": "5"}, "rationale": "test rationale that is long enough"}"#,
        )
        .unwrap();

        assert!(matches!(input.order.r#type(), OrderType::Limit { .. }));
    }

    #[test]
    fn query_tool_name() {
        assert_eq!(ToolInputValue::QueryPortfolio.name(), "query_portfolio");
        assert_eq!(
            ToolInputValue::Sleep(SleepInput {
                duration: Duration::ZERO
            })
            .name(),
            "sleep"
        );
    }
}
