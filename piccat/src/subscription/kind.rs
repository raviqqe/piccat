//! A market subscription kind.

mod error;

pub use self::error::SubscriptionKindError;
use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};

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

impl SubscriptionKind {
    /// All kinds.
    pub const ALL: [Self; 3] = [Self::MarketData, Self::MarketDepth, Self::ContractNews];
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
    type Err = SubscriptionKindError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "market_data" => Ok(Self::MarketData),
            "market_depth" => Ok(Self::MarketDepth),
            "contract_news" => Ok(Self::ContractNews),
            _ => Err(SubscriptionKindError::Parse(value.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enumerate_all_kinds() {
        assert_eq!(
            SubscriptionKind::ALL,
            [
                SubscriptionKind::MarketData,
                SubscriptionKind::MarketDepth,
                SubscriptionKind::ContractNews,
            ],
        );
    }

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
        assert_eq!(
            "dividends".parse::<SubscriptionKind>().unwrap_err(),
            SubscriptionKindError::Parse("dividends".into()),
        );
    }
}
