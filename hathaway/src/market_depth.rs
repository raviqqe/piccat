//! A market depth.

mod level;
mod update;

pub use self::{
    level::MarketDepthLevel,
    update::{MarketDepthOperation, MarketDepthSide, MarketDepthUpdate},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tracing::warn;

/// A market depth.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MarketDepth {
    // TODO Use persistent data structures.
    bids: Vec<MarketDepthLevel>,
    asks: Vec<MarketDepthLevel>,
    time: DateTime<Utc>,
}

impl MarketDepth {
    /// Creates a market depth.
    pub const fn new(
        bids: Vec<MarketDepthLevel>,
        asks: Vec<MarketDepthLevel>,
        time: DateTime<Utc>,
    ) -> Self {
        Self { bids, asks, time }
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

    /// Applies an update.
    pub fn apply(&mut self, update: MarketDepthUpdate) {
        self.time = update.time();

        let side = update.side();
        let index = update.index() as usize;
        let operation = update.operation();
        let price = update.price();
        let size = update.size();
        let market_maker = update.into_market_maker();
        let rows = self.rows_mut(side);

        match operation {
            MarketDepthOperation::Insert => {
                rows.insert(
                    index.min(rows.len()),
                    MarketDepthLevel::new(price, size, market_maker),
                );
            }
            MarketDepthOperation::Update => {
                // TODO Refactor this.
                if index < rows.len() {
                    rows[index] = MarketDepthLevel::new(price, size, market_maker);
                } else {
                    warn!(index, side = ?side, "depth update beyond known rows");
                }
            }
            MarketDepthOperation::Delete => {
                // TODO Refactor this.
                if index < rows.len() {
                    rows.remove(index);
                } else {
                    warn!(index, side = ?side, "depth delete beyond known rows");
                }
            }
        }
    }

    const fn rows_mut(&mut self, side: MarketDepthSide) -> &mut Vec<MarketDepthLevel> {
        match side {
            MarketDepthSide::Bid => &mut self.bids,
            MarketDepthSide::Ask => &mut self.asks,
        }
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

        assert_eq!(depth.time(), sample_time());
        assert_eq!(depth.bids().len(), 2);
        assert_eq!(depth.asks().len(), 1);
        assert_eq!(depth.bids()[0].price(), Decimal::new(15010, 2));
        assert_eq!(depth.bids()[0].market_maker(), Some("ARCA"));
        assert_eq!(depth.bids()[1].market_maker(), None);
        assert_eq!(depth.asks()[0].size(), 150);
    }

    #[test]
    fn create_empty() {
        let depth = MarketDepth::new(vec![], vec![], sample_time());

        assert_eq!(depth.time(), sample_time());
        assert!(depth.bids().is_empty());
        assert!(depth.asks().is_empty());
    }

    #[test]
    fn round_trip_json() {
        let depth = sample_depth();
        let json = serde_json::to_string(&depth).unwrap();

        assert_eq!(serde_json::from_str::<MarketDepth>(&json).unwrap(), depth);
    }

    mod apply {
        use super::*;

        fn insert(side: MarketDepthSide, index: u32, price: i64, size: u64) -> MarketDepthUpdate {
            MarketDepthUpdate::new(
                side,
                MarketDepthOperation::Insert,
                index,
                Decimal::new(price, 2),
                size,
                None,
                sample_time(),
            )
        }

        #[test]
        fn track_latest_update_time() {
            let later = sample_time() + chrono::Duration::seconds(1);
            let mut depth = MarketDepth::new(vec![], vec![], sample_time());

            depth.apply(MarketDepthUpdate::new(
                MarketDepthSide::Bid,
                MarketDepthOperation::Insert,
                0,
                Decimal::new(15010, 2),
                200,
                None,
                later,
            ));

            assert_eq!(depth.time(), later);
        }

        #[test]
        fn insert_keeps_rows_in_index_order() {
            let mut depth = MarketDepth::new(vec![], vec![], sample_time());

            depth.apply(insert(MarketDepthSide::Bid, 0, 15010, 200));
            depth.apply(insert(MarketDepthSide::Bid, 1, 15005, 300));
            depth.apply(insert(MarketDepthSide::Bid, 0, 15020, 100));

            assert_eq!(depth.bids().len(), 3);
            assert_eq!(depth.bids()[0].price(), Decimal::new(15020, 2));
            assert_eq!(depth.bids()[1].price(), Decimal::new(15010, 2));
            assert_eq!(depth.bids()[2].price(), Decimal::new(15005, 2));
        }

        #[test]
        fn update_replaces_row_at_index() {
            let mut depth = MarketDepth::new(vec![], vec![], sample_time());

            depth.apply(insert(MarketDepthSide::Ask, 0, 15020, 150));
            depth.apply(MarketDepthUpdate::new(
                MarketDepthSide::Ask,
                MarketDepthOperation::Update,
                0,
                Decimal::new(15022, 2),
                175,
                None,
                sample_time(),
            ));

            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15022, 2));
            assert_eq!(depth.asks()[0].size(), 175);
        }

        #[test]
        fn delete_removes_row_at_index() {
            let mut depth = MarketDepth::new(vec![], vec![], sample_time());

            depth.apply(insert(MarketDepthSide::Ask, 0, 15020, 150));
            depth.apply(insert(MarketDepthSide::Ask, 1, 15025, 250));
            depth.apply(MarketDepthUpdate::new(
                MarketDepthSide::Ask,
                MarketDepthOperation::Delete,
                0,
                Decimal::ZERO,
                0,
                None,
                sample_time(),
            ));

            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15025, 2));
        }

        #[test]
        fn ignore_update_beyond_known_rows() {
            let mut depth = MarketDepth::new(vec![], vec![], sample_time());

            depth.apply(MarketDepthUpdate::new(
                MarketDepthSide::Bid,
                MarketDepthOperation::Update,
                5,
                Decimal::new(15000, 2),
                100,
                None,
                sample_time(),
            ));

            assert!(depth.bids().is_empty());
        }

        #[test]
        fn ignore_delete_beyond_known_rows() {
            let mut depth = MarketDepth::new(vec![], vec![], sample_time());

            depth.apply(MarketDepthUpdate::new(
                MarketDepthSide::Ask,
                MarketDepthOperation::Delete,
                3,
                Decimal::ZERO,
                0,
                None,
                sample_time(),
            ));

            assert!(depth.asks().is_empty());
        }
    }
}
