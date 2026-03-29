//! A contract.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A contract.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Contract {
    id: Uuid,
    symbol: String,
    currency: String,
    exchange: String,
}

impl Contract {
    /// Creates a contract.
    pub fn new(symbol: String, currency: String, exchange: String) -> Self {
        Self {
            id: Uuid::now_v7(),
            symbol,
            currency,
            exchange,
        }
    }

    /// Restores a contract.
    pub const fn restore(id: Uuid, symbol: String, currency: String, exchange: String) -> Self {
        Self {
            id,
            symbol,
            currency,
            exchange,
        }
    }

    /// Returns an identifier.
    pub const fn id(&self) -> Uuid {
        self.id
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
        let contract = Contract::new("AAPL".into(), "USD".into(), "SMART".into());

        assert_eq!(contract.symbol(), "AAPL");
        assert_eq!(contract.currency(), "USD");
        assert_eq!(contract.exchange(), "SMART");
    }

    #[test]
    fn restore() {
        let id = Uuid::now_v7();
        let contract = Contract::restore(id, "AAPL".into(), "USD".into(), "SMART".into());

        assert_eq!(contract.id(), id);
        assert_eq!(contract.symbol(), "AAPL");
    }

    #[test]
    fn round_trip_json() {
        let contract = Contract::new("MSFT".into(), "USD".into(), "SMART".into());
        let json = serde_json::to_string(&contract).unwrap();
        let deserialized: Contract = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, contract);
    }
}
