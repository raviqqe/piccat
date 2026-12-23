use super::{DecodeError, EncodeError};
use crate::grpc::proto;
use jiff::{Timestamp, civil::Date, tz::Offset};
use piccat_core::{ContractId, Currency, Money, TickType};
use prost_types::Timestamp as ProtoTimestamp;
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
pub fn encode_timestamp(time: Timestamp) -> ProtoTimestamp {
    ProtoTimestamp {
        seconds: time.as_second(),
        nanos: time.subsec_nanosecond(),
    }
    .normalized()
}

/// Decodes a timestamp in the range supported by both protobuf and Jiff.
pub fn decode_timestamp(timestamp: ProtoTimestamp) -> Result<Timestamp, DecodeError> {
    Timestamp::new(timestamp.seconds, timestamp.nanos)
        .ok()
        .filter(|time| timestamp.nanos >= 0 && Offset::UTC.to_datetime(*time).year() >= 1)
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

impl TryFrom<Date> for proto::Date {
    type Error = EncodeError;

    fn try_from(date: Date) -> Result<Self, Self::Error> {
        Ok(Self {
            year: date.year().into(),
            month: date.month().try_into()?,
            day: date.day().try_into()?,
        })
    }
}

impl TryFrom<proto::Date> for Date {
    type Error = DecodeError;

    fn try_from(message: proto::Date) -> Result<Self, Self::Error> {
        Self::new(
            message.year.try_into()?,
            message.month.try_into()?,
            message.day.try_into()?,
        )
        .map_err(|_| DecodeError::InvalidDate(format!("{message:?}")))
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

impl TryFrom<Money> for proto::Money {
    type Error = EncodeError;

    fn try_from(money: Money) -> Result<Self, Self::Error> {
        Ok(Self {
            currency: proto::Currency::from(money.currency()) as i32,
            amount: Some(money.amount().try_into()?),
        })
    }
}

impl TryFrom<proto::Money> for Money {
    type Error = DecodeError;

    fn try_from(message: proto::Money) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .amount
                .ok_or(DecodeError::MissingField("amount"))?
                .try_into()?,
            decode_currency(message.currency)?,
        ))
    }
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
        use crate::test::sample_time;

        #[test]
        fn round_trip() {
            assert_eq!(
                decode_timestamp(encode_timestamp(sample_time())).unwrap(),
                sample_time()
            );
        }

        #[test]
        fn round_trip_with_sub_seconds() {
            let time = "2025-01-15T16:00:00.123Z".parse().unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_with_nanoseconds() {
            let time = "2025-01-15T16:00:00.123456789Z".parse().unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_before_epoch() {
            let time = "1969-07-20T20:17:40.5Z".parse().unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_minimum() {
            let time = "0001-01-01T00:00:00Z".parse().unwrap();

            assert_eq!(decode_timestamp(encode_timestamp(time)).unwrap(), time);
        }

        #[test]
        fn round_trip_maximum() {
            assert_eq!(
                decode_timestamp(encode_timestamp(Timestamp::MAX)).unwrap(),
                Timestamp::MAX
            );
        }

        #[test]
        fn encode_before_epoch() {
            assert_eq!(
                encode_timestamp("1969-12-31T23:59:59.25Z".parse().unwrap()),
                ProtoTimestamp {
                    seconds: -1,
                    nanos: 250_000_000,
                },
            );
        }

        #[test]
        fn reject_seconds_after_jiff_maximum() {
            assert!(matches!(
                decode_timestamp(ProtoTimestamp {
                    seconds: Timestamp::MAX.as_second() + 1,
                    nanos: 0,
                })
                .unwrap_err(),
                DecodeError::InvalidTimestamp(_),
            ));
        }

        #[test]
        fn reject_too_large_nanos() {
            assert!(matches!(
                decode_timestamp(ProtoTimestamp {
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
                decode_timestamp(ProtoTimestamp {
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
                decode_timestamp(ProtoTimestamp {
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
                decode_timestamp(ProtoTimestamp {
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
                decode_timestamp(ProtoTimestamp {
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
                decode_timestamp(ProtoTimestamp {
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
                decode_timestamp(ProtoTimestamp {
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

    mod date {
        use super::*;
        use jiff::civil::date;

        #[test]
        fn round_trip() {
            assert_eq!(
                Date::try_from(proto::Date::try_from(date(2026, 12, 23)).unwrap()).unwrap(),
                date(2026, 12, 23),
            );
        }

        #[test]
        fn round_trip_minimum() {
            assert_eq!(
                Date::try_from(proto::Date::try_from(Date::MIN).unwrap()).unwrap(),
                Date::MIN,
            );
        }

        #[test]
        fn round_trip_maximum() {
            assert_eq!(
                Date::try_from(proto::Date::try_from(Date::MAX).unwrap()).unwrap(),
                Date::MAX,
            );
        }

        #[test]
        fn encode() {
            assert_eq!(
                proto::Date::try_from(date(2026, 12, 23)).unwrap(),
                proto::Date {
                    year: 2026,
                    month: 12,
                    day: 23,
                },
            );
        }

        #[test]
        fn reject_overflowing_year() {
            assert!(matches!(
                Date::try_from(proto::Date {
                    year: i32::MAX,
                    month: 12,
                    day: 23,
                })
                .unwrap_err(),
                DecodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_overflowing_month() {
            assert!(matches!(
                Date::try_from(proto::Date {
                    year: 2026,
                    month: u32::MAX,
                    day: 23,
                })
                .unwrap_err(),
                DecodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_overflowing_day() {
            assert!(matches!(
                Date::try_from(proto::Date {
                    year: 2026,
                    month: 12,
                    day: u32::MAX,
                })
                .unwrap_err(),
                DecodeError::Overflow(_),
            ));
        }

        #[test]
        fn reject_out_of_range_year() {
            assert_eq!(
                Date::try_from(proto::Date {
                    year: 10_000,
                    month: 12,
                    day: 23,
                })
                .unwrap_err(),
                DecodeError::InvalidDate("Date { year: 10000, month: 12, day: 23 }".into()),
            );
        }

        #[test]
        fn reject_out_of_range_month() {
            for month in [0, 13] {
                assert!(matches!(
                    Date::try_from(proto::Date {
                        year: 2026,
                        month,
                        day: 23,
                    })
                    .unwrap_err(),
                    DecodeError::InvalidDate(_),
                ));
            }
        }

        #[test]
        fn reject_out_of_range_day() {
            for day in [0, 32] {
                assert!(matches!(
                    Date::try_from(proto::Date {
                        year: 2026,
                        month: 12,
                        day,
                    })
                    .unwrap_err(),
                    DecodeError::InvalidDate(_),
                ));
            }
        }

        #[test]
        fn reject_nonexistent_date() {
            assert!(matches!(
                Date::try_from(proto::Date {
                    year: 2026,
                    month: 2,
                    day: 29,
                })
                .unwrap_err(),
                DecodeError::InvalidDate(_),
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

    mod money {
        use super::*;

        fn sample() -> Money {
            Money::new(Decimal::new(5_000_000, 2), Currency::Usd)
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                Money::try_from(proto::Money::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn reject_missing_amount() {
            assert_eq!(
                Money::try_from(proto::Money {
                    currency: proto::Currency::Usd as i32,
                    amount: None,
                })
                .unwrap_err(),
                DecodeError::MissingField("amount"),
            );
        }

        #[test]
        fn reject_unspecified_currency() {
            assert_eq!(
                Money::try_from(proto::Money {
                    currency: proto::Currency::Unspecified as i32,
                    amount: Some(Decimal::ONE.try_into().unwrap()),
                })
                .unwrap_err(),
                DecodeError::UnknownEnum(0),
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
