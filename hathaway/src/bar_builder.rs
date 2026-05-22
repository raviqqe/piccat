//! A bar builder.

use crate::{Bar, BarInterval, BarIntervalError};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// A bar builder.
pub struct BarBuilder {
    interval: BarInterval,
    current: Option<PartialBar>,
}

impl BarBuilder {
    /// Creates a builder.
    pub const fn new(interval: BarInterval) -> Self {
        Self {
            interval,
            current: None,
        }
    }

    /// Returns an interval.
    pub const fn interval(&self) -> BarInterval {
        self.interval
    }

    /// Records a trade and returns a previous bar on bucket rollover.
    pub fn update(
        &mut self,
        price: Decimal,
        size: u64,
        time: DateTime<Utc>,
    ) -> Result<Option<Bar>, BarIntervalError> {
        let bucket = self.interval.floor(time)?;

        Ok(match &mut self.current {
            Some(current) if current.opened_at == bucket => {
                current.high = current.high.max(price);
                current.low = current.low.min(price);
                current.close = price;
                current.volume = current.volume.saturating_add(size);
                current.trade_count = current.trade_count.saturating_add(1);
                None
            }
            Some(current) if bucket < current.opened_at => None,
            _ => {
                let finalized = self.current.take().map(|current| self.bar_from(current));
                self.current = Some(PartialBar::seed(bucket, price, size));
                finalized
            }
        })
    }

    /// Finalizes an in-progress bar past its bucket boundary.
    pub fn finalize_at(&mut self, now: DateTime<Utc>) -> Option<Bar> {
        if self
            .current
            .as_ref()
            .is_some_and(|current| self.interval.next(current.opened_at) <= now)
        {
            self.current.take().map(|current| self.bar_from(current))
        } else {
            None
        }
    }

    const fn bar_from(&self, partial: PartialBar) -> Bar {
        Bar::new(
            self.interval,
            partial.opened_at,
            partial.open,
            partial.high,
            partial.low,
            partial.close,
            partial.volume,
            partial.trade_count,
        )
    }
}

struct PartialBar {
    opened_at: DateTime<Utc>,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: u64,
    trade_count: u32,
}

impl PartialBar {
    const fn seed(opened_at: DateTime<Utc>, price: Decimal, size: u64) -> Self {
        Self {
            opened_at,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: size,
            trade_count: 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn time(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
            .unwrap()
    }

    fn price(value: i64) -> Decimal {
        Decimal::new(value, 0)
    }

    mod update {
        use super::*;

        #[test]
        fn emit_nothing_on_first_trade() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            assert_eq!(
                builder
                    .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                    .unwrap(),
                None,
            );
        }

        #[test]
        fn emit_nothing_within_same_bucket() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();

            assert_eq!(
                builder
                    .update(price(101), 5, time(2026, 5, 21, 14, 37, 30))
                    .unwrap(),
                None,
            );
        }

        #[test]
        fn emit_previous_bar_on_bucket_rollover() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();
            builder
                .update(price(105), 20, time(2026, 5, 21, 14, 37, 30))
                .unwrap();
            builder
                .update(price(95), 5, time(2026, 5, 21, 14, 37, 45))
                .unwrap();

            let bar = builder
                .update(price(102), 1, time(2026, 5, 21, 14, 38, 0))
                .unwrap()
                .unwrap();

            assert_eq!(bar.interval(), BarInterval::Minute);
            assert_eq!(bar.opened_at(), time(2026, 5, 21, 14, 37, 0));
            assert_eq!(bar.open(), price(100));
            assert_eq!(bar.high(), price(105));
            assert_eq!(bar.low(), price(95));
            assert_eq!(bar.close(), price(95));
            assert_eq!(bar.volume(), 35);
            assert_eq!(bar.trade_count(), 3);
        }

        #[test]
        fn record_open_high_low_close_extremes() {
            let mut builder = BarBuilder::new(BarInterval::Hour);
            let prints = [
                (price(100), time(2026, 5, 21, 14, 0, 0)),
                (price(120), time(2026, 5, 21, 14, 10, 0)),
                (price(90), time(2026, 5, 21, 14, 20, 0)),
                (price(110), time(2026, 5, 21, 14, 50, 0)),
            ];
            for (value, when) in prints {
                builder.update(value, 1, when).unwrap();
            }

            let bar = builder
                .update(price(111), 1, time(2026, 5, 21, 15, 0, 0))
                .unwrap()
                .unwrap();

            assert_eq!(bar.open(), price(100));
            assert_eq!(bar.high(), price(120));
            assert_eq!(bar.low(), price(90));
            assert_eq!(bar.close(), price(110));
        }

        #[test]
        fn span_multiple_buckets_with_one_trade_each() {
            let mut builder = BarBuilder::new(BarInterval::Day);

            assert!(
                builder
                    .update(price(100), 1, time(2026, 5, 19, 9, 30, 0))
                    .unwrap()
                    .is_none(),
            );

            let first = builder
                .update(price(101), 1, time(2026, 5, 20, 9, 30, 0))
                .unwrap()
                .unwrap();
            assert_eq!(first.opened_at(), time(2026, 5, 19, 0, 0, 0));
            assert_eq!(first.close(), price(100));

            let second = builder
                .update(price(102), 1, time(2026, 5, 21, 9, 30, 0))
                .unwrap()
                .unwrap();
            assert_eq!(second.opened_at(), time(2026, 5, 20, 0, 0, 0));
            assert_eq!(second.close(), price(101));
        }

        #[test]
        fn ignore_out_of_order_trade() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();

            assert_eq!(
                builder
                    .update(price(50), 5, time(2026, 5, 21, 14, 30, 0))
                    .unwrap(),
                None,
            );

            let bar = builder
                .update(price(101), 1, time(2026, 5, 21, 14, 38, 0))
                .unwrap()
                .unwrap();

            assert_eq!(bar.open(), price(100));
            assert_eq!(bar.high(), price(100));
            assert_eq!(bar.low(), price(100));
            assert_eq!(bar.close(), price(100));
            assert_eq!(bar.volume(), 10);
            assert_eq!(bar.trade_count(), 1);
        }
    }

    mod finalize_at {
        use super::*;

        #[test]
        fn emit_in_progress_bar_after_boundary() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 30))
                .unwrap();

            let bar = builder.finalize_at(time(2026, 5, 21, 14, 38, 0)).unwrap();

            assert_eq!(bar.opened_at(), time(2026, 5, 21, 14, 37, 0));
            assert_eq!(bar.close(), price(100));
            assert_eq!(bar.volume(), 10);
        }

        #[test]
        fn keep_in_progress_bar_before_boundary() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();

            assert_eq!(builder.finalize_at(time(2026, 5, 21, 14, 37, 59)), None);
        }

        #[test]
        fn skip_finalize_when_idle() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            assert_eq!(builder.finalize_at(time(2026, 5, 21, 14, 38, 0)), None);
        }

        #[test]
        fn consume_in_progress_bar() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();
            builder.finalize_at(time(2026, 5, 21, 14, 38, 0));

            assert!(
                builder
                    .update(price(105), 5, time(2026, 5, 21, 14, 38, 30))
                    .unwrap()
                    .is_none(),
            );
        }
    }
}
