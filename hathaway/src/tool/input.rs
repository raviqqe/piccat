//! A tool input.

use crate::{ContractId, Currency, OrderValue};
use core::time::Duration;
use schemars::JsonSchema;
use serde::Deserialize;
use uuid::Uuid;

/// A tool input value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolInput {
    /// Queries the current portfolio.
    QueryPortfolio,
    /// Queries a contract by a symbol and a currency.
    QueryContract(ContractInput),
    /// Queries market data for a contract.
    QueryMarketData(MarketDataInput),
    /// Queries order results completed within a recent time window.
    QueryOrderResultList(OrderResultListInput),
    /// Queries the result of an order.
    QueryOrderResult(OrderResultInput),
    /// Queries total values per currency at the latest market prices.
    QueryTotalValues,
    /// Submits a trade order.
    SubmitOrder(OrderSubmissionInput),
    /// Sleeps.
    Sleep(SleepInput),
    /// Subscribes to market data for a contract.
    SubscribeContract(SubscribeContractInput),
}

impl ToolInput {
    /// Returns a name.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::QueryPortfolio => "query_portfolio",
            Self::QueryContract(_) => "query_contract",
            Self::QueryMarketData(_) => "query_market_data",
            Self::QueryOrderResultList(_) => "query_order_result_list",
            Self::QueryOrderResult(_) => "query_order_result",
            Self::QueryTotalValues => "query_total_values",
            Self::SubmitOrder(_) => "submit_order",
            Self::Sleep(_) => "sleep",
            Self::SubscribeContract(_) => "subscribe_contract",
        }
    }
}

/// A contract input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct ContractInput {
    /// A symbol.
    pub symbol: String,
    /// A currency.
    pub currency: Currency,
}

/// A market data input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct MarketDataInput {
    /// A contract ID to fetch market data for.
    pub contract_id: ContractId,
}

/// An order result list input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderResultListInput {
    /// A look-back window measured from the current time.
    pub duration: Duration,
}

/// An order result input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderResultInput {
    /// A UUID of a previously submitted order.
    pub order_id: Uuid,
}

/// An order submission input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct OrderSubmissionInput {
    /// An order to submit.
    pub order: OrderValue,
    /// A 2-4 sentence rationale for this trade.
    pub rationale: String,
}

/// A sleep input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct SleepInput {
    /// A duration to sleep.
    pub duration: Duration,
}

/// A contract subscription input.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
pub struct SubscribeContractInput {
    /// A contract ID to subscribe to.
    pub contract_id: ContractId,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OrderType, TimeInForce};

    #[test]
    fn deserialize_submit_order_market() {
        let input: OrderSubmissionInput = serde_json::from_str(
            r#"{"order": {"contract_id": 1, "side": "buy", "type": "market", "quantity": "10", "time_in_force": "fill_or_kill"}, "rationale": "test rationale that is long enough"}"#,
        )
        .unwrap();

        assert_eq!(input.order.contract_id(), ContractId::new(1));
        assert!(matches!(input.order.r#type(), OrderType::Market));
        assert_eq!(input.order.time_in_force(), TimeInForce::FillOrKill);
    }

    #[test]
    fn deserialize_submit_order_limit() {
        let input: OrderSubmissionInput = serde_json::from_str(
            r#"{"order": {"contract_id": 1, "side": "sell", "type": {"limit": {"price": "150.00"}}, "quantity": "5", "time_in_force": "day"}, "rationale": "test rationale that is long enough"}"#,
        )
        .unwrap();

        assert!(matches!(input.order.r#type(), OrderType::Limit { .. }));
        assert_eq!(input.order.time_in_force(), TimeInForce::Day);
    }

    #[test]
    fn query_tool_name() {
        assert_eq!(ToolInput::QueryPortfolio.name(), "query_portfolio");
        assert_eq!(ToolInput::QueryTotalValues.name(), "query_total_values");
        assert_eq!(
            ToolInput::Sleep(SleepInput {
                duration: Duration::ZERO
            })
            .name(),
            "sleep"
        );
        assert_eq!(
            ToolInput::QueryOrderResultList(OrderResultListInput {
                duration: Duration::ZERO
            })
            .name(),
            "query_order_result_list",
        );
    }
}
