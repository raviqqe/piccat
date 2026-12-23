//! A contract.

mod details;
mod price_increment;
mod security_type;
mod value;

pub use self::{
    details::ContractDetails, price_increment::PriceIncrement, security_type::SecurityType,
    value::ContractValue,
};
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    details: Option<ContractDetails>,
}

impl Contract {
    /// Creates a contract.
    pub const fn new(id: ContractId, symbol: String, currency: Currency, exchange: String) -> Self {
        Self {
            id,
            symbol,
            currency,
            exchange,
            details: None,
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

    /// Returns details.
    pub const fn details(&self) -> Option<&ContractDetails> {
        self.details.as_ref()
    }

    /// Sets details.
    pub fn with_details(mut self, value: Option<ContractDetails>) -> Self {
        self.details = value;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    fn create_contract() -> Contract {
        Contract::new(
            ContractId::new(1),
            "MSFT".into(),
            Currency::Usd,
            "SMART".into(),
        )
    }

    fn create_details() -> ContractDetails {
        ContractDetails::new(
            SecurityType::Stock,
            vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 2))],
            Some(Decimal::new(100, 0)),
        )
    }

    #[test]
    fn create() {
        let id = ContractId::new(42);
        let contract = Contract::new(id, "AAPL".into(), Currency::Usd, "SMART".into());

        assert_eq!(contract.id(), id);
        assert_eq!(contract.symbol(), "AAPL");
        assert_eq!(contract.currency(), Currency::Usd);
        assert!(contract.details().is_none());
    }

    #[test]
    fn set_details() {
        assert_eq!(
            create_contract()
                .with_details(Some(create_details()))
                .details(),
            Some(&create_details()),
        );
    }

    #[test]
    fn round_trip_json() {
        let contract = create_contract();
        let json = serde_json::to_string(&contract).unwrap();
        let deserialized: Contract = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, contract);
    }

    #[test]
    fn round_trip_json_with_details() {
        let contract = create_contract().with_details(Some(create_details()));
        let json = serde_json::to_string(&contract).unwrap();
        let deserialized: Contract = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, contract);
    }

    #[test]
    fn skip_missing_details_in_json() {
        let json = serde_json::to_string(&create_contract()).unwrap();

        assert!(!json.contains("details"));
    }
}
