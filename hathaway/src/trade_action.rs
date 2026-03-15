//! A trade action.

use crate::{OrderSide, OrderType};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A trade action.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct TradeAction {
    symbol: String,
    side: OrderSide,
    r#type: OrderType,
    quantity: Decimal,
    rationale: String,
    confidence: Decimal,
}

impl TradeAction {
    /// Creates a trade action.
    pub const fn new(
        symbol: String,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
        rationale: String,
        confidence: Decimal,
    ) -> Self {
        Self {
            symbol,
            side,
            r#type,
            quantity,
            rationale,
            confidence,
        }
    }

    /// Returns the ticker symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Returns the order side.
    pub const fn side(&self) -> OrderSide {
        self.side
    }

    /// Returns the order type.
    pub const fn r#type(&self) -> OrderType {
        self.r#type
    }

    /// Returns the quantity.
    pub const fn quantity(&self) -> Decimal {
        self.quantity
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
