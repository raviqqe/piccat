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
    // TODO Move this to market data?
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fifty_two_week_high: Option<Decimal>,
    // TODO Move this to market data?
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fifty_two_week_low: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revenue_growth: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    roe: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    roic: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    price_to_book: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    debt_to_equity: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    current_ratio: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    net_profit_margin: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gross_margin: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    free_cash_flow_per_share: Option<Decimal>,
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
    pub const fn with_pe_ratio(mut self, value: Option<Decimal>) -> Self {
        self.pe_ratio = value;
        self
    }

    /// Sets the earnings per share.
    pub const fn with_eps(mut self, value: Option<Decimal>) -> Self {
        self.eps = value;
        self
    }

    /// Sets the market capitalization.
    pub const fn with_market_cap(mut self, value: Option<Decimal>) -> Self {
        self.market_cap = value;
        self
    }

    /// Sets the dividend yield.
    pub const fn with_dividend_yield(mut self, value: Option<Decimal>) -> Self {
        self.dividend_yield = value;
        self
    }

    /// Sets the beta.
    pub const fn with_beta(mut self, value: Option<Decimal>) -> Self {
        self.beta = value;
        self
    }

    /// Sets the 52-week high.
    pub const fn with_fifty_two_week_high(mut self, value: Option<Decimal>) -> Self {
        self.fifty_two_week_high = value;
        self
    }

    /// Sets the 52-week low.
    pub const fn with_fifty_two_week_low(mut self, value: Option<Decimal>) -> Self {
        self.fifty_two_week_low = value;
        self
    }

    /// Returns the revenue growth.
    pub const fn revenue_growth(&self) -> Option<Decimal> {
        self.revenue_growth
    }

    /// Sets the revenue growth.
    pub const fn with_revenue_growth(mut self, value: Option<Decimal>) -> Self {
        self.revenue_growth = value;
        self
    }

    /// Returns the return on equity.
    pub const fn roe(&self) -> Option<Decimal> {
        self.roe
    }

    /// Sets the return on equity.
    pub const fn with_roe(mut self, value: Option<Decimal>) -> Self {
        self.roe = value;
        self
    }

    /// Returns the return on invested capital.
    pub const fn roic(&self) -> Option<Decimal> {
        self.roic
    }

    /// Sets the return on invested capital.
    pub const fn with_roic(mut self, value: Option<Decimal>) -> Self {
        self.roic = value;
        self
    }

    /// Returns the price-to-book ratio.
    pub const fn price_to_book(&self) -> Option<Decimal> {
        self.price_to_book
    }

    /// Sets the price-to-book ratio.
    pub const fn with_price_to_book(mut self, value: Option<Decimal>) -> Self {
        self.price_to_book = value;
        self
    }

    /// Returns the debt-to-equity ratio.
    pub const fn debt_to_equity(&self) -> Option<Decimal> {
        self.debt_to_equity
    }

    /// Sets the debt-to-equity ratio.
    pub const fn with_debt_to_equity(mut self, value: Option<Decimal>) -> Self {
        self.debt_to_equity = value;
        self
    }

    /// Returns the current ratio.
    pub const fn current_ratio(&self) -> Option<Decimal> {
        self.current_ratio
    }

    /// Sets the current ratio.
    pub const fn with_current_ratio(mut self, value: Option<Decimal>) -> Self {
        self.current_ratio = value;
        self
    }

    /// Returns the net profit margin.
    pub const fn net_profit_margin(&self) -> Option<Decimal> {
        self.net_profit_margin
    }

    /// Sets the net profit margin.
    pub const fn with_net_profit_margin(mut self, value: Option<Decimal>) -> Self {
        self.net_profit_margin = value;
        self
    }

    /// Returns the gross margin.
    pub const fn gross_margin(&self) -> Option<Decimal> {
        self.gross_margin
    }

    /// Sets the gross margin.
    pub const fn with_gross_margin(mut self, value: Option<Decimal>) -> Self {
        self.gross_margin = value;
        self
    }

    /// Returns the free cash flow per share.
    pub const fn free_cash_flow_per_share(&self) -> Option<Decimal> {
        self.free_cash_flow_per_share
    }

    /// Sets the free cash flow per share.
    pub const fn with_free_cash_flow_per_share(mut self, value: Option<Decimal>) -> Self {
        self.free_cash_flow_per_share = value;
        self
    }
}
