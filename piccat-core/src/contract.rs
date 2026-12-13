//! A contract.

mod value;

pub use self::value::ContractValue;
use crate::{ContractId, Currency};
use serde::{Deserialize, Serialize};

/// A contract.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Contract {
    id: ContractId,
    symbol: String,
    currency: Currency,
    exchange: String,
}

impl Contract {
    /// Restores a contract.
    pub const fn restore(
        id: ContractId,
        symbol: String,
        currency: Currency,
        exchange: String,
    ) -> Self {
        Self {
            id,
            symbol,
            currency,
            exchange,
        }
    }

    /// Returns an ID.
    pub const fn id(&self) -> ContractId {
        self.id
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
    fn restore() {
        let id = ContractId::new(42);
        let contract = Contract::restore(id, "AAPL".into(), Currency::Usd, "SMART".into());

        assert_eq!(contract.id(), id);
        assert_eq!(contract.symbol(), "AAPL");
        assert_eq!(contract.currency(), Currency::Usd);
    }

    #[test]
    fn round_trip_json() {
        let contract = Contract::restore(
            ContractId::new(1),
            "MSFT".into(),
            Currency::Usd,
            "SMART".into(),
        );
        let json = serde_json::to_string(&contract).unwrap();
        let deserialized: Contract = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, contract);
    }
}
