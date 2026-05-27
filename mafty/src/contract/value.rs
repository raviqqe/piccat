//! A contract.

use crate::Currency;
use serde::{Deserialize, Serialize};

/// A contract.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ContractValue {
    symbol: String,
    currency: Currency,
    exchange: String,
}

impl ContractValue {
    /// Creates a contract.
    pub const fn new(symbol: String, currency: Currency, exchange: String) -> Self {
        Self {
            symbol,
            currency,
            exchange,
        }
    }

    /// Returns a symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Returns a currency.
    pub const fn currency(&self) -> Currency {
        self.currency
    }

    /// Returns an exchange.
    pub fn exchange(&self) -> &str {
        &self.exchange
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let value = ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into());

        assert_eq!(value.symbol(), "AAPL");
        assert_eq!(value.currency(), Currency::Usd);
        assert_eq!(value.exchange(), "SMART");
    }

    #[test]
    fn round_trip_json() {
        let value = ContractValue::new("MSFT".into(), Currency::Usd, "SMART".into());
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: ContractValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }

    #[test]
    fn order_by_symbol() {
        assert!(
            ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into())
                < ContractValue::new("MSFT".into(), Currency::Usd, "SMART".into()),
        );
    }

    #[test]
    fn order_by_currency() {
        assert!(
            ContractValue::new("AAPL".into(), Currency::Eur, "SMART".into())
                < ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
        );
    }

    #[test]
    fn order_by_exchange() {
        assert!(
            ContractValue::new("AAPL".into(), Currency::Usd, "ARCA".into())
                < ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
        );
    }
}
