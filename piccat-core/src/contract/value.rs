//! A contract.

use super::SecurityType;
use crate::Currency;
use serde::{Deserialize, Serialize};

/// A contract.
#[cfg_attr(any(test, feature = "test"), derive(Clone))]
#[derive(Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ContractValue {
    symbol: String,
    currency: Currency,
    exchange: String,
    #[serde(flatten)]
    security_type: SecurityType,
}

impl ContractValue {
    /// Creates a contract.
    pub const fn new(
        symbol: String,
        currency: Currency,
        exchange: String,
        security_type: SecurityType,
    ) -> Self {
        Self {
            symbol,
            currency,
            exchange,
            security_type,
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

    /// Returns a security type.
    pub const fn security_type(&self) -> &SecurityType {
        &self.security_type
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::{Date, date};
    use rust_decimal::Decimal;

    fn create_stock(symbol: &str, currency: Currency, exchange: &str) -> ContractValue {
        ContractValue::new(
            symbol.into(),
            currency,
            exchange.into(),
            SecurityType::Stock,
        )
    }

    fn create_future(last_trading_day: Date) -> ContractValue {
        ContractValue::new(
            "ES".into(),
            Currency::Usd,
            "CME".into(),
            SecurityType::Future {
                last_trading_day,
                multiplier: Decimal::new(50, 0),
                trading_class: "ES".into(),
            },
        )
    }

    #[test]
    fn create() {
        let value = create_stock("AAPL", Currency::Usd, "SMART");

        assert_eq!(value.symbol(), "AAPL");
        assert_eq!(value.currency(), Currency::Usd);
        assert_eq!(value.exchange(), "SMART");
        assert_eq!(value.security_type(), &SecurityType::Stock);
    }

    #[test]
    fn round_trip_json() {
        let value = create_stock("MSFT", Currency::Usd, "SMART");
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: ContractValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }

    #[test]
    fn order_by_symbol() {
        assert!(
            create_stock("AAPL", Currency::Usd, "SMART")
                < create_stock("MSFT", Currency::Usd, "SMART"),
        );
    }

    #[test]
    fn order_by_currency() {
        assert!(
            create_stock("AAPL", Currency::Eur, "SMART")
                < create_stock("AAPL", Currency::Usd, "SMART"),
        );
    }

    #[test]
    fn order_by_exchange() {
        assert!(
            create_stock("AAPL", Currency::Usd, "ARCA")
                < create_stock("AAPL", Currency::Usd, "SMART"),
        );
    }

    #[test]
    fn round_trip_future_json() {
        let value = create_future(date(2026, 12, 18));
        let json = serde_json::to_string(&value).unwrap();
        let deserialized: ContractValue = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, value);
    }

    #[test]
    fn order_by_security_type() {
        assert!(create_future(date(2026, 12, 18)) < create_future(date(2027, 3, 19)));
    }
}
