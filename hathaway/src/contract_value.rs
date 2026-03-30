//! A contract.

use serde::{Deserialize, Serialize};

/// A contract.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ContractValue {
    symbol: String,
    currency: String,
    exchange: String,
}

impl ContractValue {
    /// Creates a contract.
    pub const fn new(symbol: String, currency: String, exchange: String) -> Self {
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
    pub fn currency(&self) -> &str {
        &self.currency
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
        let value = ContractValue::new("AAPL".into(), "USD".into(), "SMART".into());

        assert_eq!(value.symbol(), "AAPL");
        assert_eq!(value.currency(), "USD");
        assert_eq!(value.exchange(), "SMART");
    }

    #[test]
    fn round_trip_json() {
        let value = ContractValue::new("MSFT".into(), "USD".into(), "SMART".into());
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: ContractValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }
}
