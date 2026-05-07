//! A market depth snapshot.

mod level;
mod update;

pub use self::{
    level::MarketDepthLevel,
    update::{MarketDepthOperation, MarketDepthSide, MarketDepthUpdate},
};
use crate::ContractId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A market depth snapshot.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MarketDepth {
    contract_id: ContractId,
    bids: Vec<MarketDepthLevel>,
    asks: Vec<MarketDepthLevel>,
    time: DateTime<Utc>,
}

impl MarketDepth {
    /// Creates a market depth snapshot.
    pub const fn new(
        contract_id: ContractId,
        bids: Vec<MarketDepthLevel>,
        asks: Vec<MarketDepthLevel>,
        time: DateTime<Utc>,
    ) -> Self {
        Self {
            contract_id,
            bids,
            asks,
            time,
        }
    }

    /// Returns a contract ID.
    pub const fn contract_id(&self) -> ContractId {
        self.contract_id
    }

    /// Returns a time.
    pub const fn time(&self) -> DateTime<Utc> {
        self.time
    }

    /// Returns bid levels from best to worst.
    pub fn bids(&self) -> &[MarketDepthLevel] {
        &self.bids
    }

    /// Returns ask levels from best to worst.
    pub fn asks(&self) -> &[MarketDepthLevel] {
        &self.asks
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_depth() -> MarketDepth {
        MarketDepth::new(
            ContractId::new(7),
            vec![
                MarketDepthLevel::new(Decimal::new(15010, 2), 200, Some("ARCA".into())),
                MarketDepthLevel::new(Decimal::new(15005, 2), 350, None),
            ],
            vec![MarketDepthLevel::new(
                Decimal::new(15020, 2),
                150,
                Some("NSDQ".into()),
            )],
            sample_time(),
        )
    }

    #[test]
    fn create() {
        let depth = sample_depth();

        assert_eq!(depth.contract_id(), ContractId::new(7));
        assert_eq!(depth.time(), sample_time());
        assert_eq!(depth.bids().len(), 2);
        assert_eq!(depth.asks().len(), 1);
        assert_eq!(depth.bids()[0].price(), Decimal::new(15010, 2));
        assert_eq!(depth.bids()[0].market_maker(), Some("ARCA"));
        assert_eq!(depth.bids()[1].market_maker(), None);
        assert_eq!(depth.asks()[0].size(), 150);
    }

    #[test]
    fn round_trip_json() {
        let depth = sample_depth();
        let json = serde_json::to_string(&depth).unwrap();

        assert_eq!(serde_json::from_str::<MarketDepth>(&json).unwrap(), depth);
    }
}
