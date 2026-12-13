use super::{DecodeError, EncodeError};
use crate::proto;
use chrono::{DateTime, Datelike, Utc};
use piccat_core::{ContractId, Currency, TickType};
use prost_types::Timestamp;
use rust_decimal::Decimal;
use uuid::Uuid;

impl From<ContractId> for proto::ContractId {
    fn from(id: ContractId) -> Self {
        Self { value: id.value() }
    }
}

impl From<proto::ContractId> for ContractId {
    fn from(message: proto::ContractId) -> Self {
        Self::new(message.value)
    }
}

impl TryFrom<Decimal> for proto::Decimal {
    type Error = EncodeError;

    fn try_from(value: Decimal) -> Result<Self, Self::Error> {
        Ok(Self {
            mantissa: value.mantissa().try_into()?,
            scale: value.scale(),
        })
    }
}

impl TryFrom<proto::Decimal> for Decimal {
    type Error = DecodeError;

    fn try_from(message: proto::Decimal) -> Result<Self, Self::Error> {
        Ok(Self::try_from_i128_with_scale(
            message.mantissa.into(),
            message.scale,
        )?)
    }
}

/// Encodes a time into a timestamp.
pub fn encode_timestamp(time: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: time.timestamp(),
        nanos: time.timestamp_subsec_nanos() as i32,
    }
    .normalized()
}

/// Decodes a time from a timestamp.
pub fn decode_timestamp(timestamp: Timestamp) -> Result<DateTime<Utc>, DecodeError> {
    u32::try_from(timestamp.nanos)
        .ok()
        .filter(|nanos| *nanos < 1_000_000_000)
        .and_then(|nanos| DateTime::from_timestamp(timestamp.seconds, nanos))
        .filter(|time| (1..=9999).contains(&time.year()))
        .ok_or_else(|| DecodeError::InvalidTimestamp(format!("{timestamp:?}")))
}

impl From<Uuid> for proto::Uuid {
    fn from(id: Uuid) -> Self {
        Self {
            value: id.into_bytes().to_vec(),
        }
    }
}

impl TryFrom<proto::Uuid> for Uuid {
    type Error = DecodeError;

    fn try_from(message: proto::Uuid) -> Result<Self, Self::Error> {
        Ok(Self::from_slice(&message.value)?)
    }
}

impl From<Currency> for proto::Currency {
    fn from(currency: Currency) -> Self {
        match currency {
            Currency::Cad => Self::Cad,
            Currency::Eur => Self::Eur,
            Currency::Jpy => Self::Jpy,
            Currency::Usd => Self::Usd,
        }
    }
}

impl TryFrom<proto::Currency> for Currency {
    type Error = DecodeError;

    fn try_from(currency: proto::Currency) -> Result<Self, Self::Error> {
        Ok(match currency {
            proto::Currency::Cad => Self::Cad,
            proto::Currency::Eur => Self::Eur,
            proto::Currency::Jpy => Self::Jpy,
            proto::Currency::Usd => Self::Usd,
            proto::Currency::Unspecified => return Err(DecodeError::UnknownEnum(0)),
        })
    }
}

/// Decodes a currency from a raw tag.
pub fn decode_currency(tag: i32) -> Result<Currency, DecodeError> {
    proto::Currency::try_from(tag)?.try_into()
}

impl From<TickType> for proto::TickType {
    fn from(tick_type: TickType) -> Self {
        match tick_type {
            TickType::Ask => Self::Ask,
            TickType::AverageVolume => Self::AverageVolume,
            TickType::Bid => Self::Bid,
            TickType::Close => Self::Close,
            TickType::FiftyTwoWeekHigh => Self::FiftyTwoWeekHigh,
            TickType::FiftyTwoWeekLow => Self::FiftyTwoWeekLow,
            TickType::FiveMinuteVolume => Self::FiveMinuteVolume,
            TickType::High => Self::High,
            TickType::HistoricalVolatility => Self::HistoricalVolatility,
            TickType::ImpliedVolatility => Self::ImpliedVolatility,
            TickType::Last => Self::Last,
            TickType::Low => Self::Low,
            TickType::Open => Self::Open,
            TickType::TenMinuteVolume => Self::TenMinuteVolume,
            TickType::ThirteenWeekHigh => Self::ThirteenWeekHigh,
            TickType::ThirteenWeekLow => Self::ThirteenWeekLow,
            TickType::ThreeMinuteVolume => Self::ThreeMinuteVolume,
            TickType::TwentySixWeekHigh => Self::TwentySixWeekHigh,
            TickType::TwentySixWeekLow => Self::TwentySixWeekLow,
            TickType::Volume => Self::Volume,
            TickType::Vwap => Self::Vwap,
        }
    }
}

impl TryFrom<proto::TickType> for TickType {
    type Error = DecodeError;

    fn try_from(tick_type: proto::TickType) -> Result<Self, Self::Error> {
        Ok(match tick_type {
            proto::TickType::Ask => Self::Ask,
            proto::TickType::AverageVolume => Self::AverageVolume,
            proto::TickType::Bid => Self::Bid,
            proto::TickType::Close => Self::Close,
            proto::TickType::FiftyTwoWeekHigh => Self::FiftyTwoWeekHigh,
            proto::TickType::FiftyTwoWeekLow => Self::FiftyTwoWeekLow,
            proto::TickType::FiveMinuteVolume => Self::FiveMinuteVolume,
            proto::TickType::High => Self::High,
            proto::TickType::HistoricalVolatility => Self::HistoricalVolatility,
            proto::TickType::ImpliedVolatility => Self::ImpliedVolatility,
            proto::TickType::Last => Self::Last,
            proto::TickType::Low => Self::Low,
            proto::TickType::Open => Self::Open,
            proto::TickType::TenMinuteVolume => Self::TenMinuteVolume,
            proto::TickType::ThirteenWeekHigh => Self::ThirteenWeekHigh,
            proto::TickType::ThirteenWeekLow => Self::ThirteenWeekLow,
            proto::TickType::ThreeMinuteVolume => Self::ThreeMinuteVolume,
            proto::TickType::TwentySixWeekHigh => Self::TwentySixWeekHigh,
            proto::TickType::TwentySixWeekLow => Self::TwentySixWeekLow,
            proto::TickType::Volume => Self::Volume,
            proto::TickType::Vwap => Self::Vwap,
            proto::TickType::Unspecified => return Err(DecodeError::UnknownEnum(0)),
        })
    }
}

/// Decodes a tick type from a raw tag.
pub fn decode_tick_type(tag: i32) -> Result<TickType, DecodeError> {
    proto::TickType::try_from(tag)?.try_into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    mod contract_id {
        use super::*;

        #[test]
        fn round_trip() {
            let id = ContractId::new(42);

            assert_eq!(ContractId::from(proto::ContractId::from(id)), id);
        }
    }

    mod decimal {
        use super::*;

        #[test]
        fn round_trip_integer() {
            let value = Decimal::new(150, 0);

            assert_eq!(
                Decimal::try_from(proto::Decimal::try_from(value).unwrap()).unwrap(),
                value
            );
        }

        #[test]
        fn round_trip_fractional() {
            let value = Decimal::new(15099, 2);

            assert_eq!(
                Decimal::try_from(proto::Decimal::try_from(value).unwrap()).unwrap(),
                value
            );
        }

        #[test]
        fn round_trip_negative() {
            let value = Decimal::new(-15099, 2);

            assert_eq!(
                Decimal::try_from(proto::Decimal::try_from(value).unwrap()).unwrap(),
                value
            );
        }

        #[test]
        fn round_trip_zero() {
            assert_eq!(
                Decimal::try_from(proto::Decimal::try_from(Decimal::ZERO).unwrap()).unwrap(),
                Decimal::ZERO,
            );
        }

        #[test]
        fn reject_overflowing_mantissa() {
            assert!(matches!(
                proto::Decimal::try_from(Decimal::MAX).unwrap_err(),
                EncodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_invalid_decimal() {
            assert!(matches!(
                Decimal::try_from(proto::Decimal {
                    mantissa: 0,
                    scale: u32::MAX,
                })
                .unwrap_err(),
                DecodeError::InvalidDecimal(_),
            ));
        }
    }

    mod timestamp {
        use super::*;
        use chrono::Timelike;

        #[test]
        fn round_trip() {
            let time = Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_with_sub_seconds() {
            let time = Utc
                .with_ymd_and_hms(2025, 1, 15, 16, 0, 0)
                .unwrap()
                .checked_add_signed(chrono::Duration::milliseconds(123))
                .unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_with_nanoseconds() {
            let time = Utc
                .with_ymd_and_hms(2025, 1, 15, 16, 0, 0)
                .unwrap()
                .with_nanosecond(123_456_789)
                .unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_before_epoch() {
            let time = Utc
                .with_ymd_and_hms(1969, 7, 20, 20, 17, 40)
                .unwrap()
                .with_nanosecond(500_000_000)
                .unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_minimum() {
            let time = Utc.with_ymd_and_hms(1, 1, 1, 0, 0, 0).unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_maximum() {
            let time = Utc
                .with_ymd_and_hms(9999, 12, 31, 23, 59, 59)
                .unwrap()
                .with_nanosecond(999_999_999)
                .unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn encode_before_epoch() {
            assert_eq!(
                encode_timestamp(
                    Utc.with_ymd_and_hms(1969, 12, 31, 23, 59, 59)
                        .unwrap()
                        .with_nanosecond(250_000_000)
                        .unwrap(),
                ),
                Timestamp {
                    seconds: -1,
                    nanos: 250_000_000,
                },
            );
        }

        #[test]
        fn encode_leap_second() {
            assert_eq!(
                encode_timestamp(
                    Utc.with_ymd_and_hms(2016, 12, 31, 23, 59, 59)
                        .unwrap()
                        .with_nanosecond(1_500_000_000)
                        .unwrap(),
                ),
                Timestamp {
                    seconds: 1_483_228_800,
                    nanos: 500_000_000,
                },
            );
        }

        #[test]
        fn reject_too_large_nanos() {
            assert!(matches!(
                decode_timestamp(Timestamp {
                    seconds: 1,
                    nanos: 1_000_000_000,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }

        #[test]
        fn reject_leap_second() {
            assert!(matches!(
                decode_timestamp(Timestamp {
                    seconds: 1_483_228_799,
                    nanos: 1_000_000_000,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }

        #[test]
        fn reject_negative_nanos() {
            assert!(matches!(
                decode_timestamp(Timestamp {
                    seconds: 1,
                    nanos: -1,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }

        #[test]
        fn reject_seconds_before_minimum() {
            assert!(matches!(
                decode_timestamp(Timestamp {
                    seconds: -62_135_596_801,
                    nanos: 999_999_999,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }

        #[test]
        fn reject_seconds_after_maximum() {
            assert!(matches!(
                decode_timestamp(Timestamp {
                    seconds: 253_402_300_800,
                    nanos: 0,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }

        #[test]
        fn reject_minimum_integer_seconds() {
            assert!(matches!(
                decode_timestamp(Timestamp {
                    seconds: i64::MIN,
                    nanos: 0,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }

        #[test]
        fn reject_maximum_integer_seconds() {
            assert!(matches!(
                decode_timestamp(Timestamp {
                    seconds: i64::MAX,
                    nanos: 0,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }
    }

    mod uuid {
        use super::*;

        #[test]
        fn round_trip() {
            let id = Uuid::now_v7();

            assert_eq!(Uuid::try_from(proto::Uuid::from(id)).unwrap(), id);
        }

        #[test]
        fn reject_invalid_uuid() {
            assert!(matches!(
                Uuid::try_from(proto::Uuid {
                    value: vec![0u8; 1],
                })
                .unwrap_err(),
                DecodeError::InvalidUuid(_),
            ));
        }
    }

    mod currency {
        use super::*;

        #[test]
        fn round_trip_each_variant() {
            for currency in Currency::ALL {
                assert_eq!(
                    Currency::try_from(proto::Currency::from(*currency)).unwrap(),
                    *currency,
                );
            }
        }

        #[test]
        fn reject_unspecified() {
            assert_eq!(
                Currency::try_from(proto::Currency::Unspecified).unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_known_tag() {
            assert_eq!(
                decode_currency(proto::Currency::Usd as i32).unwrap(),
                Currency::Usd,
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_currency(99).unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }
    }

    mod tick_type {
        use super::*;

        #[test]
        fn round_trip_each_variant() {
            for tick_type in [
                TickType::Ask,
                TickType::AverageVolume,
                TickType::Bid,
                TickType::Close,
                TickType::FiftyTwoWeekHigh,
                TickType::FiftyTwoWeekLow,
                TickType::FiveMinuteVolume,
                TickType::High,
                TickType::HistoricalVolatility,
                TickType::ImpliedVolatility,
                TickType::Last,
                TickType::Low,
                TickType::Open,
                TickType::TenMinuteVolume,
                TickType::ThirteenWeekHigh,
                TickType::ThirteenWeekLow,
                TickType::ThreeMinuteVolume,
                TickType::TwentySixWeekHigh,
                TickType::TwentySixWeekLow,
                TickType::Volume,
                TickType::Vwap,
            ] {
                assert_eq!(
                    TickType::try_from(proto::TickType::from(tick_type)).unwrap(),
                    tick_type,
                );
            }
        }

        #[test]
        fn reject_unspecified() {
            assert_eq!(
                TickType::try_from(proto::TickType::Unspecified).unwrap_err(),
                DecodeError::UnknownEnum(0),
            );
        }

        #[test]
        fn decode_unknown_tag() {
            assert_eq!(
                decode_tick_type(99).unwrap_err(),
                DecodeError::UnknownEnum(99),
            );
        }
    }
}
