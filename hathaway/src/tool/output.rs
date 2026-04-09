//! A tool output.

use super::ToolError;
use crate::{Contract, MarketData, Order, OrderFulfillment, Portfolio};
use serde::Serialize;

/// A tool output value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolOutput {
    /// A portfolio.
    QueryPortfolio(Result<Box<Portfolio>, ToolError>),
    /// A contract.
    QueryContract(Result<Box<Contract>, ToolError>),
    /// Market data.
    QueryMarketData(Result<Box<MarketData>, ToolError>),
    /// An order result.
    QueryOrderResult(Result<Box<OrderResultOutput>, ToolError>),
    /// An order submission.
    SubmitOrder(Result<Box<OrderResultOutput>, ToolError>),
    /// A sleep.
    Sleep(Result<(), ToolError>),
    /// A contract subscription.
    SubscribeContract(Result<(), ToolError>),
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
