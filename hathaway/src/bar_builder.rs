//! A bar builder.

mod error;

pub use self::error::BarBuilderError;
use crate::{Bar, BarInterval};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// A bar builder.
pub struct BarBuilder {
    interval: BarInterval,
    current: Option<PartialBar>,
    last_time: Option<DateTime<Utc>>,
}

impl BarBuilder {
    /// Creates a builder.
    pub const fn new(interval: BarInterval) -> Self {
        Self {
            interval,
            current: None,
            last_time: None,
        }
    }

    /// Returns an interval.
    pub const fn interval(&self) -> BarInterval {
        self.interval
    }

    /// Records a trade and returns finalized bars on bucket rollover.
    pub fn update(
        &mut self,
        price: Decimal,
        size: u64,
        time: DateTime<Utc>,
    ) -> Result<Vec<Bar>, BarBuilderError> {
        if self.last_time.is_some_and(|last| time < last) {
            return Err(BarBuilderError::OutOfOrder(time));
        }

        let bucket = self.interval.floor(time)?;
        self.last_time = Some(time);

        Ok(match &mut self.current {
            Some(current) if current.opened_at == bucket => {
                current.high = current.high.max(price);
                current.low = current.low.min(price);
                current.close = price;
                current.volume += size;
                current.trade_count += 1;

                vec![]
            }
            Some(_) | None => {
                let mut bars = vec![];

                if let Some(partial) = self.current.take() {
                    let bar = Bar::new(
                        self.interval,
                        partial.opened_at,
                        partial.open,
                        partial.high,
                        partial.low,
                        partial.close,
                        partial.volume,
                        partial.trade_count,
                    );
                    let close = bar.close();
                    let mut next_time = self.interval.next(bar.opened_at());
                    bars.push(bar);

                    while next_time < bucket {
                        bars.push(Bar::new(
                            self.interval,
                            next_time,
                            close,
                            close,
                            close,
                            close,
                            0,
                            0,
                        ));
                        next_time = self.interval.next(next_time);
                    }
                }

                self.current = Some(PartialBar::new(bucket, price, size));

                bars
            }
        })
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
    const fn new(opened_at: DateTime<Utc>, price: Decimal, size: u64) -> Self {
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

            assert!(
                builder
                    .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                    .unwrap()
                    .is_empty(),
            );
        }

        #[test]
        fn emit_nothing_within_same_bucket() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();

            assert!(
                builder
                    .update(price(101), 5, time(2026, 5, 21, 14, 37, 30))
                    .unwrap()
                    .is_empty(),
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

            let bars = builder
                .update(price(102), 1, time(2026, 5, 21, 14, 38, 0))
                .unwrap();

            assert_eq!(bars.len(), 1);
            let bar = bars[0];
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

            let bars = builder
                .update(price(111), 1, time(2026, 5, 21, 15, 0, 0))
                .unwrap();
            let bar = bars[0];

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
                    .is_empty(),
            );

            let bars = builder
                .update(price(101), 1, time(2026, 5, 20, 9, 30, 0))
                .unwrap();
            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].opened_at(), time(2026, 5, 19, 0, 0, 0));
            assert_eq!(bars[0].close(), price(100));

            let bars = builder
                .update(price(102), 1, time(2026, 5, 21, 9, 30, 0))
                .unwrap();
            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].opened_at(), time(2026, 5, 20, 0, 0, 0));
            assert_eq!(bars[0].close(), price(101));
        }

        #[test]
        fn reject_out_of_order_trade_within_bucket() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 30))
                .unwrap();

            assert_eq!(
                builder
                    .update(price(101), 5, time(2026, 5, 21, 14, 37, 10))
                    .unwrap_err(),
                BarBuilderError::OutOfOrder(time(2026, 5, 21, 14, 37, 10)),
            );
        }

        #[test]
        fn reject_out_of_order_trade_from_earlier_bucket() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();

            assert_eq!(
                builder
                    .update(price(50), 5, time(2026, 5, 21, 14, 30, 0))
                    .unwrap_err(),
                BarBuilderError::OutOfOrder(time(2026, 5, 21, 14, 30, 0)),
            );
        }

        #[test]
        fn accept_same_time_as_previous_trade() {
            let mut builder = BarBuilder::new(BarInterval::Minute);

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 30))
                .unwrap();

            assert!(
                builder
                    .update(price(105), 5, time(2026, 5, 21, 14, 37, 30))
                    .unwrap()
                    .is_empty(),
            );
        }

        #[test]
        fn fill_gap_buckets_with_carry_forward() {
            let mut builder = BarBuilder::new(BarInterval::Day);

            builder
                .update(price(100), 1, time(2026, 5, 19, 9, 30, 0))
                .unwrap();

            let bars = builder
                .update(price(110), 1, time(2026, 5, 23, 9, 30, 0))
                .unwrap();

            assert_eq!(bars.len(), 4);

            assert_eq!(bars[0].opened_at(), time(2026, 5, 19, 0, 0, 0));
            assert_eq!(bars[0].close(), price(100));
            assert_eq!(bars[0].volume(), 1);
            assert_eq!(bars[0].trade_count(), 1);

            for index in 1..=3 {
                assert_eq!(
                    bars[index].opened_at(),
                    time(2026, 5, 19 + index as u32, 0, 0, 0)
                );
                assert_eq!(bars[index].open(), price(100));
                assert_eq!(bars[index].high(), price(100));
                assert_eq!(bars[index].low(), price(100));
                assert_eq!(bars[index].close(), price(100));
                assert_eq!(bars[index].volume(), 0);
                assert_eq!(bars[index].trade_count(), 0);
            }
        }

        #[test]
        fn skip_carry_forward_when_buckets_are_adjacent() {
            let mut builder = BarBuilder::new(BarInterval::Day);

            builder
                .update(price(100), 1, time(2026, 5, 19, 9, 30, 0))
                .unwrap();

            let bars = builder
                .update(price(110), 1, time(2026, 5, 20, 9, 30, 0))
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].opened_at(), time(2026, 5, 19, 0, 0, 0));
        }
    }
}
