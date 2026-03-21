//! A trade action.

use crate::Order;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A trade action.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct TradeAction {
    order: Order,
    rationale: String,
    confidence: Decimal,
}

impl TradeAction {
    /// Creates a trade action.
    pub const fn new(order: Order, rationale: String, confidence: Decimal) -> Self {
        Self {
            order,
            rationale,
            confidence,
        }
    }

    /// Returns the order.
    pub const fn order(&self) -> &Order {
        &self.order
    }

    /// Returns the rationale for this action.
    pub fn rationale(&self) -> &str {
        &self.rationale
    }

    /// Returns the confidence level between 0 and 1.
    pub const fn confidence(&self) -> Decimal {
        self.confidence
    }
}
