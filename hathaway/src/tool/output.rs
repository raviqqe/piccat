//! A tool output.

use super::ToolError;
use crate::{Contract, Currency, MarketData, Order, OrderFulfillment, Portfolio};
use alloc::collections::BTreeMap;
use rust_decimal::Decimal;
use serde::Serialize;

/// A tool output value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolOutput {
    /// A portfolio.
    QueryPortfolio(Result<Box<Portfolio>, ToolError>),
    /// Contracts.
    QueryContract(Result<Vec<Contract>, ToolError>),
    /// Market data.
    QueryMarketData(Result<Box<MarketData>, ToolError>),
    /// An order result list.
    QueryOrderResultList(Result<Vec<OrderResultOutput>, ToolError>),
    /// An order result.
    QueryOrderResult(Result<Box<OrderResultOutput>, ToolError>),
    /// Total values per currency.
    QueryTotalValues(Result<BTreeMap<Currency, Decimal>, ToolError>),
    /// An order submission.
    SubmitOrder(Result<Box<OrderResultOutput>, ToolError>),
    /// A sleep.
    Sleep(Result<(), ToolError>),
    /// A contract subscription.
    SubscribeContract(Result<(), ToolError>),
}

impl ToolOutput {
    /// Returns an error if the output is an error.
    pub const fn error(&self) -> Option<&ToolError> {
        match self {
            Self::QueryPortfolio(Err(error))
            | Self::QueryContract(Err(error))
            | Self::QueryMarketData(Err(error))
            | Self::QueryOrderResultList(Err(error))
            | Self::QueryOrderResult(Err(error))
            | Self::QueryTotalValues(Err(error))
            | Self::SubmitOrder(Err(error))
            | Self::Sleep(Err(error))
            | Self::SubscribeContract(Err(error)) => Some(error),
            Self::QueryPortfolio(Ok(_))
            | Self::QueryContract(Ok(_))
            | Self::QueryMarketData(Ok(_))
            | Self::QueryOrderResultList(Ok(_))
            | Self::QueryOrderResult(Ok(_))
            | Self::QueryTotalValues(Ok(_))
            | Self::SubmitOrder(Ok(_))
            | Self::Sleep(Ok(_))
            | Self::SubscribeContract(Ok(_)) => None,
        }
    }
}

/// An order result output.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OrderResultOutput {
    /// The order.
    pub order: Order,
    /// The fulfillment on success, an error message on failure, or `None`
    /// while still pending.
    pub result: Option<Result<OrderFulfillment, String>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn return_error_on_failure() {
        assert_eq!(
            ToolOutput::Sleep(Err(ToolError::Execution("fail".into()))).error(),
            Some(&ToolError::Execution("fail".into())),
        );
    }

    #[test]
    fn return_none_on_success() {
        assert_eq!(ToolOutput::Sleep(Ok(())).error(), None);
    }
}
