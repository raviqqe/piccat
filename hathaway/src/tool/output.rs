//! A tool output.

use super::ToolError;
use crate::{MarketData, Order, OrderFulfillment, Portfolio};
use serde::Serialize;

/// A tool output value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolOutput {
    /// A portfolio.
    QueryPortfolio(Result<Box<Portfolio>, ToolError>),
    /// Market data.
    QueryMarketData(Result<Box<MarketData>, ToolError>),
    /// An order status.
    QueryOrderStatus(Result<Box<OrderStatusOutput>, ToolError>),
    /// An order submission.
    SubmitOrder(Result<Box<OrderStatusOutput>, ToolError>),
    /// A sleep.
    Sleep(Result<(), ToolError>),
}

/// An order status output.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OrderStatusOutput {
    /// The order.
    pub order: Order,
    /// The fulfillment on success, an error message on failure, or `None`
    /// while still pending.
    pub result: Option<Result<OrderFulfillment, String>>,
}
