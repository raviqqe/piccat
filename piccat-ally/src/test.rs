use chrono::{TimeZone, Utc};
use core::time::Duration;
use piccat_core::Bar;
use rust_decimal::Decimal;

pub fn bar(minute: u64, close: Decimal) -> Bar {
    create_bar(minute, close, 100, 10)
}

pub fn carry_forward_bar(minute: u64, close: Decimal) -> Bar {
    create_bar(minute, close, 0, 0)
}

fn create_bar(minute: u64, close: Decimal, volume: u64, trade_count: u32) -> Bar {
    Bar::new(
        Duration::from_mins(1),
        Utc.with_ymd_and_hms(2026, 10, 15, 14, 0, 0).unwrap() + Duration::from_mins(minute),
        close,
        close,
        close,
        close,
        volume,
        trade_count,
    )
}
