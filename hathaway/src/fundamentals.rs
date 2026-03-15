//! Fundamental data for an asset.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Fundamental data for an asset.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct Fundamentals {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pe_ratio: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    eps: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    market_cap: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dividend_yield: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    beta: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fifty_two_week_high: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fifty_two_week_low: Option<Decimal>,
}

impl Fundamentals {
    /// Creates fundamental data.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the price-to-earnings ratio.
    pub const fn pe_ratio(&self) -> Option<Decimal> {
        self.pe_ratio
    }

    /// Returns the earnings per share.
    pub const fn eps(&self) -> Option<Decimal> {
        self.eps
    }

    /// Returns the market capitalization.
    pub const fn market_cap(&self) -> Option<Decimal> {
        self.market_cap
    }

    /// Returns the dividend yield.
    pub const fn dividend_yield(&self) -> Option<Decimal> {
        self.dividend_yield
    }

    /// Returns the beta.
    pub const fn beta(&self) -> Option<Decimal> {
        self.beta
    }

    /// Returns the 52-week high.
    pub const fn fifty_two_week_high(&self) -> Option<Decimal> {
        self.fifty_two_week_high
    }

    /// Returns the 52-week low.
    pub const fn fifty_two_week_low(&self) -> Option<Decimal> {
        self.fifty_two_week_low
    }

    /// Sets the price-to-earnings ratio.
    pub const fn set_pe_ratio(mut self, value: Decimal) -> Self {
        self.pe_ratio = Some(value);
        self
    }

    /// Sets the earnings per share.
    pub const fn set_eps(mut self, value: Decimal) -> Self {
        self.eps = Some(value);
        self
    }

    /// Sets the market capitalization.
    pub const fn set_market_cap(mut self, value: Decimal) -> Self {
        self.market_cap = Some(value);
        self
    }

    /// Sets the dividend yield.
    pub const fn set_dividend_yield(mut self, value: Decimal) -> Self {
        self.dividend_yield = Some(value);
        self
    }

    /// Sets the beta.
    pub const fn set_beta(mut self, value: Decimal) -> Self {
        self.beta = Some(value);
        self
    }

    /// Sets the 52-week high.
    pub const fn set_fifty_two_week_high(mut self, value: Decimal) -> Self {
        self.fifty_two_week_high = Some(value);
        self
    }

    /// Sets the 52-week low.
    pub const fn set_fifty_two_week_low(mut self, value: Decimal) -> Self {
        self.fifty_two_week_low = Some(value);
        self
    }
}
