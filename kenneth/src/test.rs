use chrono::{TimeZone, Utc};
use core::time::Duration;
use mafty::Bar;
use rust_decimal::Decimal;

pub fn bar(minute: u64, close: Decimal) -> Bar {
    Bar::new(
        Duration::from_mins(1),
        Utc.with_ymd_and_hms(2026, 10, 15, 14, 0, 0).unwrap() + Duration::from_mins(minute),
        close,
        close,
        close,
        close,
        100,
        10,
    )
}
