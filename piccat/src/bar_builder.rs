//! A bar builder.

mod error;

pub use self::error::BarBuilderError;
use core::time::Duration;
use jiff::Timestamp;
use piccat_core::Bar;
use rust_decimal::Decimal;

// Repeating quotients at full precision overflow 64-bit mantissas of encoded decimals.
const VWAP_SCALE: u32 = 8;

/// A bar builder.
pub struct BarBuilder {
    interval: Duration,
    current: Option<PartialBar>,
    last_time: Option<Timestamp>,
}

impl BarBuilder {
    /// Creates a builder.
    pub const fn new(interval: Duration) -> Result<Self, BarBuilderError> {
        if interval.is_zero() || interval.as_nanos() > i64::MAX as u128 {
            return Err(BarBuilderError::Interval(interval));
        }

        Ok(Self {
            interval,
            current: None,
            last_time: None,
        })
    }

    /// Updates itself with a trade.
    pub fn update(
        &mut self,
        price: Decimal,
        size: u64,
        time: Timestamp,
    ) -> Result<Vec<Bar>, BarBuilderError> {
        if self.last_time.is_some_and(|last| time < last) {
            return Err(BarBuilderError::OutOfOrder(time));
        }

        let nanos = time.as_nanosecond();
        let bucket =
            Timestamp::from_nanosecond(nanos - nanos.rem_euclid(self.interval.as_nanos() as i128))
                .map_err(|error| BarBuilderError::Rounding(error.to_string()))?;
        self.last_time = Some(time);

        Ok(match &mut self.current {
            Some(current) if current.opened_at == bucket => {
                current.high = current.high.max(price);
                current.low = current.low.min(price);
                current.close = price;
                current.volume += size;
                current.trade_count += 1;
                current.turnover += price * Decimal::from(size);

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
                        partial
                            .turnover
                            .checked_div(partial.volume.into())
                            .map_or(partial.close, |price| price.round_dp(VWAP_SCALE)),
                    );
                    let close = bar.close();
                    let mut next_time = bar.opened_at() + self.interval;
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
                            close,
                        ));
                        next_time += self.interval;
                    }
                }

                self.current = Some(PartialBar::new(bucket, price, size));

                bars
            }
        })
    }
}

struct PartialBar {
    opened_at: Timestamp,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: u64,
    trade_count: u32,
    turnover: Decimal,
}

impl PartialBar {
    fn new(opened_at: Timestamp, price: Decimal, size: u64) -> Self {
        Self {
            opened_at,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: size,
            trade_count: 1,
            turnover: price * Decimal::from(size),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::{civil::datetime, tz::Offset};

    fn time(year: i16, month: i8, day: i8, hour: i8, minute: i8, second: i8) -> Timestamp {
        Offset::UTC
            .to_timestamp(datetime(year, month, day, hour, minute, second, 0))
            .unwrap()
    }

    fn price(value: i64) -> Decimal {
        Decimal::new(value, 0)
    }

    mod new {
        use super::*;

        #[test]
        fn accept_minimum_interval() {
            assert!(BarBuilder::new(Duration::from_nanos(1)).is_ok());
        }

        #[test]
        fn accept_maximum_interval() {
            assert!(BarBuilder::new(Duration::from_nanos(i64::MAX as u64)).is_ok());
        }

        #[test]
        fn reject_zero_interval() {
            assert_eq!(
                BarBuilder::new(Duration::ZERO).err(),
                Some(BarBuilderError::Interval(Duration::ZERO)),
            );
        }

        #[test]
        fn reject_interval_above_maximum() {
            let interval = Duration::from_nanos(i64::MAX as u64 + 1);

            assert_eq!(
                BarBuilder::new(interval).err(),
                Some(BarBuilderError::Interval(interval)),
            );
        }

        #[test]
        fn reject_maximum_duration() {
            assert_eq!(
                BarBuilder::new(Duration::MAX).err(),
                Some(BarBuilderError::Interval(Duration::MAX)),
            );
        }
    }

    mod update {
        use super::*;

        #[test]
        fn emit_nothing_on_first_trade() {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

            assert!(
                builder
                    .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                    .unwrap()
                    .is_empty(),
            );
        }

        #[test]
        fn emit_nothing_within_same_bucket() {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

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
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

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
            assert_eq!(bar.interval(), Duration::from_mins(1));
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
            let mut builder = BarBuilder::new(Duration::from_hours(1)).unwrap();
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
        fn align_bar_to_interval() {
            let mut builder = BarBuilder::new(Duration::from_hours(4)).unwrap();

            builder
                .update(price(100), 1, time(2026, 5, 21, 14, 37, 0))
                .unwrap();

            let bars = builder
                .update(price(101), 1, time(2026, 5, 21, 16, 1, 0))
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].interval(), Duration::from_hours(4));
            assert_eq!(bars[0].opened_at(), time(2026, 5, 21, 12, 0, 0));
        }

        #[test]
        fn align_bar_to_sub_minute_interval() {
            let mut builder = BarBuilder::new(Duration::from_secs(15)).unwrap();

            builder
                .update(price(100), 1, time(2026, 5, 21, 14, 37, 42))
                .unwrap();

            let bars = builder
                .update(price(101), 1, time(2026, 5, 21, 14, 37, 50))
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].opened_at(), time(2026, 5, 21, 14, 37, 30));
        }

        #[test]
        fn align_bar_before_epoch() {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

            builder
                .update(price(100), 1, time(1969, 12, 31, 23, 59, 30))
                .unwrap();

            let bars = builder
                .update(price(101), 1, time(1970, 1, 1, 0, 0, 0))
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].opened_at(), time(1969, 12, 31, 23, 59, 0));
        }

        #[test]
        fn span_multiple_buckets_with_one_trade_each() {
            let mut builder = BarBuilder::new(Duration::from_hours(24)).unwrap();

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
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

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
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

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
        fn round_down_before_epoch() {
            let mut builder = BarBuilder::new(Duration::from_millis(250)).unwrap();

            builder
                .update(price(100), 1, Timestamp::constant(0, -1))
                .unwrap();

            let bars = builder
                .update(price(110), 1, Timestamp::UNIX_EPOCH)
                .unwrap();

            assert_eq!(bars.len(), 1);
            assert_eq!(bars[0].opened_at(), Timestamp::constant(0, -250_000_000));
        }

        #[test]
        fn reject_bucket_before_minimum() {
            assert!(matches!(
                BarBuilder::new(Duration::from_hours(24))
                    .unwrap()
                    .update(price(100), 1, Timestamp::MIN)
                    .unwrap_err(),
                BarBuilderError::Rounding(_),
            ));
        }

        #[test]
        fn accept_same_time_as_previous_trade() {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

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
            let mut builder = BarBuilder::new(Duration::from_hours(24)).unwrap();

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

            for (index, bar) in bars.iter().enumerate().take(3 + 1).skip(1) {
                assert_eq!(bar.opened_at(), time(2026, 5, 19 + index as i8, 0, 0, 0));
                assert_eq!(bar.open(), price(100));
                assert_eq!(bar.high(), price(100));
                assert_eq!(bar.low(), price(100));
                assert_eq!(bar.close(), price(100));
                assert_eq!(bar.volume(), 0);
                assert_eq!(bar.trade_count(), 0);
                assert_eq!(bar.vwap(), price(100));
            }
        }

        #[test]
        fn skip_carry_forward_when_buckets_are_adjacent() {
            let mut builder = BarBuilder::new(Duration::from_hours(24)).unwrap();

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

    mod vwap {
        use super::*;

        fn calculate(trades: &[(Decimal, u64)]) -> Decimal {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

            for &(price, size) in trades {
                builder
                    .update(price, size, time(2026, 5, 21, 14, 37, 0))
                    .unwrap();
            }

            builder
                .update(price(1), 1, time(2026, 5, 21, 14, 38, 0))
                .unwrap()[0]
                .vwap()
        }

        #[test]
        fn average_single_trade() {
            assert_eq!(calculate(&[(price(100), 10)]), price(100));
        }

        #[test]
        fn weight_trades_by_size() {
            assert_eq!(
                calculate(&[(price(100), 1), (price(110), 3)]),
                Decimal::new(1075, 1),
            );
        }

        #[test]
        fn round_repeating_quotient() {
            assert_eq!(
                calculate(&[(price(100), 1), (price(101), 2)]),
                Decimal::new(10_066_666_667, 8),
            );
        }

        #[test]
        fn restart_in_next_bar() {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

            builder
                .update(price(100), 10, time(2026, 5, 21, 14, 37, 0))
                .unwrap();
            builder
                .update(price(200), 5, time(2026, 5, 21, 14, 38, 0))
                .unwrap();

            assert_eq!(
                builder
                    .update(price(300), 1, time(2026, 5, 21, 14, 39, 0))
                    .unwrap()[0]
                    .vwap(),
                price(200),
            );
        }

        #[test]
        fn use_close_price_for_zero_size_trades() {
            assert_eq!(
                calculate(&[(price(100), 0), (price(120), 0), (price(115), 0)]),
                price(115),
            );
        }

        #[test]
        fn use_close_price_for_carry_forward_bar() {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

            builder
                .update(price(100), 1, time(2026, 5, 21, 14, 37, 0))
                .unwrap();
            builder
                .update(price(110), 1, time(2026, 5, 21, 14, 37, 30))
                .unwrap();

            assert_eq!(
                builder
                    .update(price(120), 1, time(2026, 5, 21, 14, 39, 0))
                    .unwrap()
                    .iter()
                    .map(Bar::vwap)
                    .collect::<Vec<_>>(),
                [price(105), price(110)],
            );
        }
    }
}
