//! A security type.

use super::OptionRight;
use core::fmt::{self, Display, Formatter};
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A security type with the terms that identify its contracts.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case", tag = "security_type")]
pub enum SecurityType {
    /// A future.
    Future {
        /// A last trading day.
        last_trading_day: Date,
        /// A multiplier.
        multiplier: Decimal,
        /// A trading class.
        trading_class: String,
    },
    /// An option on a stock or an index.
    Option {
        /// A last trading day.
        last_trading_day: Date,
        /// A strike.
        strike: Decimal,
        /// A right.
        right: OptionRight,
        /// A multiplier.
        multiplier: Decimal,
        /// A trading class.
        trading_class: String,
    },
    /// A stock.
    Stock,
}

impl SecurityType {
    /// Returns a last trading day.
    pub const fn last_trading_day(&self) -> Option<Date> {
        match self {
            Self::Future {
                last_trading_day, ..
            }
            | Self::Option {
                last_trading_day, ..
            } => Some(*last_trading_day),
            Self::Stock => None,
        }
    }

    /// Returns a strike.
    pub const fn strike(&self) -> Option<Decimal> {
        match self {
            Self::Option { strike, .. } => Some(*strike),
            Self::Future { .. } | Self::Stock => None,
        }
    }

    /// Returns an option right.
    pub const fn right(&self) -> Option<OptionRight> {
        match self {
            Self::Option { right, .. } => Some(*right),
            Self::Future { .. } | Self::Stock => None,
        }
    }

    /// Returns a multiplier.
    pub const fn multiplier(&self) -> Option<Decimal> {
        match self {
            Self::Future { multiplier, .. } | Self::Option { multiplier, .. } => Some(*multiplier),
            Self::Stock => None,
        }
    }

    /// Returns a trading class.
    pub fn trading_class(&self) -> Option<&str> {
        match self {
            Self::Future { trading_class, .. } | Self::Option { trading_class, .. } => {
                Some(trading_class)
            }
            Self::Stock => None,
        }
    }
}

impl Display for SecurityType {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::Future { .. } => "future",
            Self::Option { .. } => "option",
            Self::Stock => "stock",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    fn create_future() -> SecurityType {
        SecurityType::Future {
            last_trading_day: date(2026, 12, 18),
            multiplier: Decimal::new(1, 1),
            trading_class: "MBT".into(),
        }
    }

    fn create_option() -> SecurityType {
        SecurityType::Option {
            last_trading_day: date(2026, 12, 17),
            strike: Decimal::new(60_005, 1),
            right: OptionRight::Call,
            multiplier: Decimal::new(100, 0),
            trading_class: "SPX".into(),
        }
    }

    #[test]
    fn return_future_terms() {
        let future = create_future();

        assert_eq!(future.last_trading_day(), Some(date(2026, 12, 18)));
        assert_eq!(future.strike(), None);
        assert_eq!(future.right(), None);
        assert_eq!(future.multiplier(), Some(Decimal::new(1, 1)));
        assert_eq!(future.trading_class(), Some("MBT"));
    }

    #[test]
    fn return_option_terms() {
        let option = create_option();

        assert_eq!(option.last_trading_day(), Some(date(2026, 12, 17)));
        assert_eq!(option.strike(), Some(Decimal::new(60_005, 1)));
        assert_eq!(option.right(), Some(OptionRight::Call));
        assert_eq!(option.multiplier(), Some(Decimal::new(100, 0)));
        assert_eq!(option.trading_class(), Some("SPX"));
    }

    #[test]
    fn return_no_stock_terms() {
        assert_eq!(SecurityType::Stock.last_trading_day(), None);
        assert_eq!(SecurityType::Stock.strike(), None);
        assert_eq!(SecurityType::Stock.right(), None);
        assert_eq!(SecurityType::Stock.multiplier(), None);
        assert_eq!(SecurityType::Stock.trading_class(), None);
    }

    #[test]
    fn display_future() {
        assert_eq!(create_future().to_string(), "future");
    }

    #[test]
    fn display_option() {
        assert_eq!(create_option().to_string(), "option");
    }

    #[test]
    fn display_stock() {
        assert_eq!(SecurityType::Stock.to_string(), "stock");
    }

    #[test]
    fn serialize_future() {
        assert_eq!(
            serde_json::to_string(&create_future()).unwrap(),
            r#"{"security_type":"future","last_trading_day":"2026-12-18","multiplier":"0.1","trading_class":"MBT"}"#,
        );
    }

    #[test]
    fn serialize_option() {
        assert_eq!(
            serde_json::to_string(&create_option()).unwrap(),
            r#"{"security_type":"option","last_trading_day":"2026-12-17","strike":"6000.5","right":"call","multiplier":"100","trading_class":"SPX"}"#,
        );
    }

    #[test]
    fn serialize_stock() {
        assert_eq!(
            serde_json::to_string(&SecurityType::Stock).unwrap(),
            r#"{"security_type":"stock"}"#,
        );
    }

    #[test]
    fn round_trip_json() {
        for security_type in [create_future(), create_option(), SecurityType::Stock] {
            let json = serde_json::to_string(&security_type).unwrap();
            let deserialized: SecurityType = serde_json::from_str(&json).unwrap();

            assert_eq!(deserialized, security_type);
        }
    }

    #[test]
    fn reject_option_without_strike() {
        assert!(
            serde_json::from_str::<SecurityType>(
                r#"{"security_type":"option","last_trading_day":"2026-12-17","right":"call","multiplier":"100","trading_class":"SPX"}"#,
            )
            .is_err()
        );
    }
}
