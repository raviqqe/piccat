use crate::{MarketDepthLevel, MarketDepthOperation, MarketDepthSide, MarketDepthUpdate};
use chrono::{DateTime, Utc};
use tracing::warn;

// TODO Merge into `MarketDepth`.
#[derive(Debug)]
pub struct OrderBook {
    // TODO Use persistent data structures.
    bids: Vec<MarketDepthLevel>,
    asks: Vec<MarketDepthLevel>,
    time: DateTime<Utc>,
}

impl OrderBook {
    pub const fn new(time: DateTime<Utc>) -> Self {
        Self {
            bids: vec![],
            asks: vec![],
            time,
        }
    }

    pub fn snapshot(
        &self,
        side: MarketDepthSide,
        levels: usize,
    ) -> impl Iterator<Item = &MarketDepthLevel> {
        match side {
            MarketDepthSide::Bid => self.bids.iter(),
            MarketDepthSide::Ask => self.asks.iter(),
        }
        .take(levels)
    }

    pub const fn time(&self) -> DateTime<Utc> {
        self.time
    }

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
    fn create_empty() {
        let book = OrderBook::new(sample_time());

        assert_eq!(book.snapshot(MarketDepthSide::Bid, 5).count(), 0);
        assert_eq!(book.snapshot(MarketDepthSide::Ask, 5).count(), 0);
        assert_eq!(book.time(), sample_time());
    }

    #[test]
    fn track_latest_update_time() {
        let later = sample_time() + chrono::Duration::seconds(1);
        let mut book = OrderBook::new(sample_time());

        book.apply(MarketDepthUpdate::new(
            MarketDepthSide::Bid,
            MarketDepthOperation::Insert,
            0,
            Decimal::new(15010, 2),
            200,
            None,
            later,
        ));

        assert_eq!(book.time(), later);
    }

    #[test]
    fn insert_keeps_rows_in_index_order() {
        let mut book = OrderBook::new(sample_time());

        book.apply(insert(MarketDepthSide::Bid, 0, 15010, 200));
        book.apply(insert(MarketDepthSide::Bid, 1, 15005, 300));
        book.apply(insert(MarketDepthSide::Bid, 0, 15020, 100));

        let bids = book.snapshot(MarketDepthSide::Bid, 5).collect::<Vec<_>>();

        assert_eq!(bids.len(), 3);
        assert_eq!(bids[0].price(), Decimal::new(15020, 2));
        assert_eq!(bids[1].price(), Decimal::new(15010, 2));
        assert_eq!(bids[2].price(), Decimal::new(15005, 2));
    }

    #[test]
    fn update_replaces_row_at_index() {
        let mut book = OrderBook::new(sample_time());

        book.apply(insert(MarketDepthSide::Ask, 0, 15020, 150));
        book.apply(MarketDepthUpdate::new(
            MarketDepthSide::Ask,
            MarketDepthOperation::Update,
            0,
            Decimal::new(15022, 2),
            175,
            None,
            sample_time(),
        ));

        let asks = book.snapshot(MarketDepthSide::Ask, 5).collect::<Vec<_>>();

        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0].price(), Decimal::new(15022, 2));
        assert_eq!(asks[0].size(), 175);
    }

    #[test]
    fn delete_removes_row_at_index() {
        let mut book = OrderBook::new(sample_time());

        book.apply(insert(MarketDepthSide::Ask, 0, 15020, 150));
        book.apply(insert(MarketDepthSide::Ask, 1, 15025, 250));
        book.apply(MarketDepthUpdate::new(
            MarketDepthSide::Ask,
            MarketDepthOperation::Delete,
            0,
            Decimal::ZERO,
            0,
            None,
            sample_time(),
        ));

        let asks = book.snapshot(MarketDepthSide::Ask, 5).collect::<Vec<_>>();

        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0].price(), Decimal::new(15025, 2));
    }

    #[test]
    fn snapshot_caps_at_levels() {
        let mut book = OrderBook::new(sample_time());

        for index in 0..5 {
            book.apply(insert(
                MarketDepthSide::Bid,
                index,
                15000 - i64::from(index),
                100,
            ));
        }

        assert_eq!(book.snapshot(MarketDepthSide::Bid, 3).count(), 3);
    }

    #[test]
    fn ignore_update_beyond_known_rows() {
        let mut book = OrderBook::new(sample_time());

        book.apply(MarketDepthUpdate::new(
            MarketDepthSide::Bid,
            MarketDepthOperation::Update,
            5,
            Decimal::new(15000, 2),
            100,
            None,
            sample_time(),
        ));

        assert_eq!(book.snapshot(MarketDepthSide::Bid, 10).count(), 0);
    }

    #[test]
    fn ignore_delete_beyond_known_rows() {
        let mut book = OrderBook::new(sample_time());

        book.apply(MarketDepthUpdate::new(
            MarketDepthSide::Ask,
            MarketDepthOperation::Delete,
            3,
            Decimal::ZERO,
            0,
            None,
            sample_time(),
        ));

        assert_eq!(book.snapshot(MarketDepthSide::Ask, 10).count(), 0);
    }
}
