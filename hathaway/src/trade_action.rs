//! A trade action.

use crate::OrderValue;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A trade action.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct TradeAction {
    order: OrderValue,
    rationale: String,
    confidence: Decimal,
}

impl TradeAction {
    /// Creates a trade action.
    pub const fn new(order: OrderValue, rationale: String, confidence: Decimal) -> Self {
        Self {
            order,
            rationale,
            confidence,
        }
    }

    /// Returns an order.
    pub const fn order(&self) -> &OrderValue {
        &self.order
    }

    /// Returns the rationale for this action.
    pub fn rationale(&self) -> &str {
        &self.rationale
    }

    /// Returns a confidence level between 0 and 1.
    pub const fn confidence(&self) -> Decimal {
        self.confidence
    }
}
