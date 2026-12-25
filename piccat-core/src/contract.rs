//! A contract.

mod option_right;
mod price_increment;
mod security_type;
mod value;

pub use self::{
    option_right::{OptionRight, OptionRightError},
    price_increment::PriceIncrement,
    security_type::SecurityType,
    value::ContractValue,
};
use crate::{ContractId, Currency};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A contract.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Contract {
    id: ContractId,
    symbol: String,
    currency: Currency,
    exchange: String,
    #[serde(flatten)]
    security_type: SecurityType,
    price_increments: Vec<PriceIncrement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lot_size: Option<Decimal>,
}

impl Contract {
    /// Creates a contract.
    pub const fn new(
        id: ContractId,
        symbol: String,
        currency: Currency,
        exchange: String,
        security_type: SecurityType,
        price_increments: Vec<PriceIncrement>,
        lot_size: Option<Decimal>,
    ) -> Self {
        Self {
            id,
            symbol,
            currency,
            exchange,
            security_type,
            price_increments,
            lot_size,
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

    /// Returns a security type.
    pub const fn security_type(&self) -> &SecurityType {
        &self.security_type
    }

    /// Returns price increments.
    pub fn price_increments(&self) -> &[PriceIncrement] {
        &self.price_increments
    }

    /// Returns a lot size.
    pub const fn lot_size(&self) -> Option<Decimal> {
        self.lot_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    fn create_increments() -> Vec<PriceIncrement> {
        vec![
            PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 1)),
            PriceIncrement::new(Decimal::new(10_000, 0), Decimal::new(5, 1)),
        ]
    }

    fn create_contract(lot_size: Option<Decimal>) -> Contract {
        Contract::new(
            ContractId::new(1),
            "7203".into(),
            Currency::Jpy,
            "TSEJ".into(),
            SecurityType::Stock,
            create_increments(),
            lot_size,
        )
    }

    #[test]
    fn create() {
        let contract = create_contract(Some(Decimal::new(100, 0)));

        assert_eq!(contract.id(), ContractId::new(1));
        assert_eq!(contract.symbol(), "7203");
        assert_eq!(contract.currency(), Currency::Jpy);
        assert_eq!(contract.exchange(), "TSEJ");
        assert_eq!(contract.security_type(), &SecurityType::Stock);
        assert_eq!(contract.price_increments(), create_increments());
        assert_eq!(contract.lot_size(), Some(Decimal::new(100, 0)));
    }

    #[test]
    fn round_trip_json() {
        for lot_size in [None, Some(Decimal::new(100, 0))] {
            let contract = create_contract(lot_size);
            let json = serde_json::to_string(&contract).unwrap();
            let deserialized: Contract = serde_json::from_str(&json).unwrap();

            assert_eq!(deserialized, contract);
        }
    }

    #[test]
    fn round_trip_json_with_option() {
        let contract = Contract::new(
            ContractId::new(2),
            "SPX".into(),
            Currency::Usd,
            "CBOE".into(),
            SecurityType::Option {
                last_trading_day: date(2026, 12, 17),
                strike: Decimal::new(6000, 0),
                right: OptionRight::Put,
                multiplier: Decimal::new(100, 0),
                trading_class: "SPX".into(),
            },
            create_increments(),
            None,
        );
        let json = serde_json::to_string(&contract).unwrap();
        let deserialized: Contract = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, contract);
    }

    #[test]
    fn skip_missing_lot_size_in_json() {
        assert!(
            !serde_json::to_string(&create_contract(None))
                .unwrap()
                .contains("lot_size")
        );
    }
}
