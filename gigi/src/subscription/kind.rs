//! A market subscription kind.

use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use mafty::store::StoreError;

/// A market subscription kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubscriptionKind {
    /// A market data subscription.
    MarketData,
    /// A market depth subscription.
    MarketDepth,
    /// A contract news subscription.
    ContractNews,
}

impl Display for SubscriptionKind {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::MarketData => "market_data",
            Self::MarketDepth => "market_depth",
            Self::ContractNews => "contract_news",
        })
    }
}

impl FromStr for SubscriptionKind {
    type Err = StoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "market_data" => Ok(Self::MarketData),
            "market_depth" => Ok(Self::MarketDepth),
            "contract_news" => Ok(Self::ContractNews),
            _ => Err(StoreError::new(format!(
                "invalid subscription kind: {value}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_kinds() {
        assert_eq!(SubscriptionKind::MarketData.to_string(), "market_data");
        assert_eq!(SubscriptionKind::MarketDepth.to_string(), "market_depth");
        assert_eq!(SubscriptionKind::ContractNews.to_string(), "contract_news");
    }

    #[test]
    fn parse_kinds() {
        assert_eq!(
            "market_data".parse::<SubscriptionKind>().unwrap(),
            SubscriptionKind::MarketData,
        );
        assert_eq!(
            "market_depth".parse::<SubscriptionKind>().unwrap(),
            SubscriptionKind::MarketDepth,
        );
        assert_eq!(
            "contract_news".parse::<SubscriptionKind>().unwrap(),
            SubscriptionKind::ContractNews,
        );
    }

    #[test]
    fn reject_unknown_kind() {
        assert!("dividends".parse::<SubscriptionKind>().is_err());
    }
}
