use super::{
    DecodeError, EncodeError,
    common::{decode_tick_type, decode_timestamp, encode_timestamp},
};
use crate::grpc::proto;
use piccat_core::{Bar, MarketData, MarketDataHistory, MarketDepth, MarketDepthLevel, Tick};
use rust_decimal::Decimal;

impl TryFrom<Tick<Decimal>> for proto::PriceTick {
    type Error = EncodeError;

    fn try_from(tick: Tick<Decimal>) -> Result<Self, Self::Error> {
        Ok(Self {
            r#type: proto::TickType::from(tick.r#type()) as i32,
            value: Some(tick.value().try_into()?),
            time: Some(encode_timestamp(tick.time())),
        })
    }
}

impl TryFrom<proto::PriceTick> for Tick<Decimal> {
    type Error = DecodeError;

    fn try_from(message: proto::PriceTick) -> Result<Self, Self::Error> {
        Ok(Self::new(
            decode_tick_type(message.r#type)?,
            message
                .value
                .ok_or(DecodeError::MissingField("value"))?
                .try_into()?,
            decode_timestamp(message.time.ok_or(DecodeError::MissingField("time"))?)?,
        ))
    }
}

impl TryFrom<Tick<u64>> for proto::SizeTick {
    type Error = EncodeError;

    fn try_from(tick: Tick<u64>) -> Result<Self, Self::Error> {
        Ok(Self {
            r#type: proto::TickType::from(tick.r#type()) as i32,
            value: tick.value().try_into()?,
            time: Some(encode_timestamp(tick.time())),
        })
    }
}

impl TryFrom<proto::SizeTick> for Tick<u64> {
    type Error = DecodeError;

    fn try_from(message: proto::SizeTick) -> Result<Self, Self::Error> {
        Ok(Self::new(
            decode_tick_type(message.r#type)?,
            message.value.try_into()?,
            decode_timestamp(message.time.ok_or(DecodeError::MissingField("time"))?)?,
        ))
    }
}

impl TryFrom<MarketData> for proto::MarketData {
    type Error = EncodeError;

    fn try_from(data: MarketData) -> Result<Self, Self::Error> {
        Ok(Self {
            contract_id: Some(data.contract_id().into()),
            timestamp: Some(encode_timestamp(data.timestamp())),
            open: encode_optional_decimal(data.open())?,
            high: encode_optional_decimal(data.high())?,
            low: encode_optional_decimal(data.low())?,
            close: encode_optional_decimal(data.close())?,
            last: encode_optional_decimal(data.last())?,
            last_size: data.last_size(),
            volume: data.volume(),
            bid: encode_optional_decimal(data.bid())?,
            ask: encode_optional_decimal(data.ask())?,
            bid_size: data.bid_size(),
            ask_size: data.ask_size(),
            average_volume: data.average_volume(),
            historical_volatility: encode_optional_decimal(data.historical_volatility())?,
            implied_volatility: encode_optional_decimal(data.implied_volatility())?,
            three_minute_volume: data.three_minute_volume(),
            five_minute_volume: data.five_minute_volume(),
            ten_minute_volume: data.ten_minute_volume(),
            thirteen_week_high: encode_optional_decimal(data.thirteen_week_high())?,
            thirteen_week_low: encode_optional_decimal(data.thirteen_week_low())?,
            twenty_six_week_high: encode_optional_decimal(data.twenty_six_week_high())?,
            twenty_six_week_low: encode_optional_decimal(data.twenty_six_week_low())?,
            fifty_two_week_high: encode_optional_decimal(data.fifty_two_week_high())?,
            fifty_two_week_low: encode_optional_decimal(data.fifty_two_week_low())?,
            vwap: encode_optional_decimal(data.vwap())?,
        })
    }
}

fn encode_optional_decimal(value: Option<Decimal>) -> Result<Option<proto::Decimal>, EncodeError> {
    value.map(TryInto::try_into).transpose()
}

impl TryFrom<proto::MarketData> for MarketData {
    type Error = DecodeError;

    fn try_from(message: proto::MarketData) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .contract_id
                .ok_or(DecodeError::MissingField("contract_id"))?
                .into(),
            decode_timestamp(
                message
                    .timestamp
                    .ok_or(DecodeError::MissingField("timestamp"))?,
            )?,
        )
        .with_open(decode_optional_decimal(message.open)?)
        .with_high(decode_optional_decimal(message.high)?)
        .with_low(decode_optional_decimal(message.low)?)
        .with_close(decode_optional_decimal(message.close)?)
        .with_last(decode_optional_decimal(message.last)?)
        .with_last_size(message.last_size)
        .with_volume(message.volume)
        .with_bid(decode_optional_decimal(message.bid)?)
        .with_ask(decode_optional_decimal(message.ask)?)
        .with_bid_size(message.bid_size)
        .with_ask_size(message.ask_size)
        .with_average_volume(message.average_volume)
        .with_historical_volatility(decode_optional_decimal(message.historical_volatility)?)
        .with_implied_volatility(decode_optional_decimal(message.implied_volatility)?)
        .with_three_minute_volume(message.three_minute_volume)
        .with_five_minute_volume(message.five_minute_volume)
        .with_ten_minute_volume(message.ten_minute_volume)
        .with_thirteen_week_high(decode_optional_decimal(message.thirteen_week_high)?)
        .with_thirteen_week_low(decode_optional_decimal(message.thirteen_week_low)?)
        .with_twenty_six_week_high(decode_optional_decimal(message.twenty_six_week_high)?)
        .with_twenty_six_week_low(decode_optional_decimal(message.twenty_six_week_low)?)
        .with_fifty_two_week_high(decode_optional_decimal(message.fifty_two_week_high)?)
        .with_fifty_two_week_low(decode_optional_decimal(message.fifty_two_week_low)?)
        .with_vwap(decode_optional_decimal(message.vwap)?))
    }
}

fn decode_optional_decimal(value: Option<proto::Decimal>) -> Result<Option<Decimal>, DecodeError> {
    value.map(Decimal::try_from).transpose()
}

impl TryFrom<MarketDataHistory> for proto::MarketDataHistory {
    type Error = EncodeError;

    fn try_from(history: MarketDataHistory) -> Result<Self, Self::Error> {
        Ok(Self {
            contract_id: Some(history.contract_id().into()),
            since: Some(encode_timestamp(history.since())),
            price_ticks: history
                .price_ticks()
                .iter()
                .copied()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            size_ticks: history
                .size_ticks()
                .iter()
                .copied()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl TryFrom<proto::MarketDataHistory> for MarketDataHistory {
    type Error = DecodeError;

    fn try_from(message: proto::MarketDataHistory) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .contract_id
                .ok_or(DecodeError::MissingField("contract_id"))?
                .into(),
            decode_timestamp(message.since.ok_or(DecodeError::MissingField("since"))?)?,
            message
                .price_ticks
                .into_iter()
                .map(Tick::<Decimal>::try_from)
                .collect::<Result<_, _>>()?,
            message
                .size_ticks
                .into_iter()
                .map(Tick::<u64>::try_from)
                .collect::<Result<_, _>>()?,
        ))
    }
}

impl TryFrom<Bar> for proto::Bar {
    type Error = EncodeError;

    fn try_from(bar: Bar) -> Result<Self, Self::Error> {
        Ok(Self {
            interval: Some(bar.interval().try_into()?),
            opened_at: Some(encode_timestamp(bar.opened_at())),
            open: Some(bar.open().try_into()?),
            high: Some(bar.high().try_into()?),
            low: Some(bar.low().try_into()?),
            close: Some(bar.close().try_into()?),
            volume: bar.volume(),
            trade_count: bar.trade_count(),
            vwap: Some(bar.vwap().try_into()?),
        })
    }
}

impl TryFrom<proto::Bar> for Bar {
    type Error = DecodeError;

    fn try_from(message: proto::Bar) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .interval
                .ok_or(DecodeError::MissingField("interval"))?
                .try_into()?,
            decode_timestamp(
                message
                    .opened_at
                    .ok_or(DecodeError::MissingField("opened_at"))?,
            )?,
            message
                .open
                .ok_or(DecodeError::MissingField("open"))?
                .try_into()?,
            message
                .high
                .ok_or(DecodeError::MissingField("high"))?
                .try_into()?,
            message
                .low
                .ok_or(DecodeError::MissingField("low"))?
                .try_into()?,
            message
                .close
                .ok_or(DecodeError::MissingField("close"))?
                .try_into()?,
            message.volume,
            message.trade_count,
            message
                .vwap
                .ok_or(DecodeError::MissingField("vwap"))?
                .try_into()?,
        ))
    }
}

impl TryFrom<&MarketDepthLevel> for proto::MarketDepthLevel {
    type Error = EncodeError;

    fn try_from(level: &MarketDepthLevel) -> Result<Self, Self::Error> {
        Ok(Self {
            price: Some(level.price().try_into()?),
            size: level.size(),
            market_maker: level.market_maker().map(str::to_owned),
        })
    }
}

impl TryFrom<proto::MarketDepthLevel> for MarketDepthLevel {
    type Error = DecodeError;

    fn try_from(message: proto::MarketDepthLevel) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .price
                .ok_or(DecodeError::MissingField("price"))?
                .try_into()?,
            message.size,
            message.market_maker,
        ))
    }
}

impl TryFrom<MarketDepth> for proto::MarketDepth {
    type Error = EncodeError;

    fn try_from(depth: MarketDepth) -> Result<Self, Self::Error> {
        Ok(Self {
            bids: depth
                .bids()
                .iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            asks: depth
                .asks()
                .iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            time: Some(encode_timestamp(depth.time())),
        })
    }
}

impl TryFrom<proto::MarketDepth> for MarketDepth {
    type Error = DecodeError;

    fn try_from(message: proto::MarketDepth) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .bids
                .into_iter()
                .map(MarketDepthLevel::try_from)
                .collect::<Result<_, _>>()?,
            message
                .asks
                .into_iter()
                .map(MarketDepthLevel::try_from)
                .collect::<Result<_, _>>()?,
            decode_timestamp(message.time.ok_or(DecodeError::MissingField("time"))?)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::sample_time;
    use piccat_core::{ContractId, TickType};

    mod price_tick {
        use super::*;

        #[test]
        fn round_trip() {
            let tick = Tick::new(TickType::Close, Decimal::new(15100, 2), sample_time());

            assert_eq!(
                Tick::<Decimal>::try_from(proto::PriceTick::try_from(tick).unwrap()).unwrap(),
                tick
            );
        }

        #[test]
        fn reject_missing_value() {
            assert_eq!(
                Tick::<Decimal>::try_from(proto::PriceTick {
                    r#type: proto::TickType::Close as i32,
                    value: None,
                    time: Some(encode_timestamp(sample_time())),
                })
                .unwrap_err(),
                DecodeError::MissingField("value"),
            );
        }

        #[test]
        fn reject_missing_time() {
            assert_eq!(
                Tick::<Decimal>::try_from(proto::PriceTick {
                    r#type: proto::TickType::Close as i32,
                    value: Some(Decimal::ZERO.try_into().unwrap()),
                    time: None,
                })
                .unwrap_err(),
                DecodeError::MissingField("time"),
            );
        }
    }

    mod size_tick {
        use super::*;

        #[test]
        fn round_trip() {
            let tick = Tick::new(TickType::Volume, 1_000_000u64, sample_time());

            assert_eq!(
                Tick::<u64>::try_from(proto::SizeTick::try_from(tick).unwrap()).unwrap(),
                tick
            );
        }

        #[test]
        fn reject_missing_time() {
            assert_eq!(
                Tick::<u64>::try_from(proto::SizeTick {
                    r#type: proto::TickType::Volume as i32,
                    value: 0,
                    time: None,
                })
                .unwrap_err(),
                DecodeError::MissingField("time"),
            );
        }
    }

    mod market_data {
        use super::*;

        fn sample() -> MarketData {
            MarketData::new(ContractId::new(7), sample_time())
                .with_open(Some(Decimal::new(14900, 2)))
                .with_high(Some(Decimal::new(15200, 2)))
                .with_low(Some(Decimal::new(14850, 2)))
                .with_close(Some(Decimal::new(15100, 2)))
                .with_last(Some(Decimal::new(15050, 2)))
                .with_last_size(Some(100))
                .with_volume(Some(1_000_000))
                .with_bid(Some(Decimal::new(15045, 2)))
                .with_ask(Some(Decimal::new(15055, 2)))
                .with_bid_size(Some(200))
                .with_ask_size(Some(150))
                .with_average_volume(Some(2_500_000))
                .with_historical_volatility(Some(Decimal::new(2500, 4)))
                .with_implied_volatility(Some(Decimal::new(3000, 4)))
                .with_three_minute_volume(Some(50_000))
                .with_five_minute_volume(Some(80_000))
                .with_ten_minute_volume(Some(150_000))
                .with_thirteen_week_high(Some(Decimal::new(16000, 2)))
                .with_thirteen_week_low(Some(Decimal::new(13000, 2)))
                .with_twenty_six_week_high(Some(Decimal::new(17000, 2)))
                .with_twenty_six_week_low(Some(Decimal::new(12000, 2)))
                .with_fifty_two_week_high(Some(Decimal::new(18000, 2)))
                .with_fifty_two_week_low(Some(Decimal::new(11000, 2)))
                .with_vwap(Some(Decimal::new(15050, 2)))
        }

        #[test]
        fn round_trip_all_fields() {
            assert_eq!(
                MarketData::try_from(proto::MarketData::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn round_trip_only_required_fields() {
            let build = || MarketData::new(ContractId::new(1), sample_time());

            assert_eq!(
                MarketData::try_from(proto::MarketData::try_from(build()).unwrap()).unwrap(),
                build(),
            );
        }

        #[test]
        fn reject_missing_contract_id() {
            assert_eq!(
                MarketData::try_from(proto::MarketData {
                    contract_id: None,
                    timestamp: Some(encode_timestamp(sample_time())),
                    ..Default::default()
                })
                .unwrap_err(),
                DecodeError::MissingField("contract_id"),
            );
        }

        #[test]
        fn reject_missing_timestamp() {
            assert_eq!(
                MarketData::try_from(proto::MarketData {
                    contract_id: Some(proto::ContractId { value: 1 }),
                    timestamp: None,
                    ..Default::default()
                })
                .unwrap_err(),
                DecodeError::MissingField("timestamp"),
            );
        }
    }

    mod market_data_history {
        use super::*;

        #[test]
        fn round_trip() {
            let build = || {
                MarketDataHistory::new(
                    ContractId::new(7),
                    sample_time(),
                    vec![Tick::new(
                        TickType::Last,
                        Decimal::new(15100, 2),
                        sample_time(),
                    )],
                    vec![Tick::new(TickType::Volume, 1_000_000u64, sample_time())],
                )
            };

            assert_eq!(
                MarketDataHistory::try_from(proto::MarketDataHistory::try_from(build()).unwrap())
                    .unwrap(),
                build(),
            );
        }

        #[test]
        fn round_trip_empty_ticks() {
            let build =
                || MarketDataHistory::new(ContractId::new(1), sample_time(), vec![], vec![]);

            assert_eq!(
                MarketDataHistory::try_from(proto::MarketDataHistory::try_from(build()).unwrap())
                    .unwrap(),
                build(),
            );
        }

        #[test]
        fn reject_missing_contract_id() {
            assert_eq!(
                MarketDataHistory::try_from(proto::MarketDataHistory {
                    contract_id: None,
                    since: Some(encode_timestamp(sample_time())),
                    price_ticks: vec![],
                    size_ticks: vec![],
                })
                .unwrap_err(),
                DecodeError::MissingField("contract_id"),
            );
        }

        #[test]
        fn reject_missing_since() {
            assert_eq!(
                MarketDataHistory::try_from(proto::MarketDataHistory {
                    contract_id: Some(proto::ContractId { value: 1 }),
                    since: None,
                    price_ticks: vec![],
                    size_ticks: vec![],
                })
                .unwrap_err(),
                DecodeError::MissingField("since"),
            );
        }
    }

    mod bar {
        use super::*;
        use crate::bar_builder::BarBuilder;
        use core::time::Duration;

        fn sample() -> Bar {
            Bar::new(
                Duration::from_mins(5),
                sample_time(),
                Decimal::new(14900, 2),
                Decimal::new(15200, 2),
                Decimal::new(14850, 2),
                Decimal::new(15100, 2),
                1_000_000,
                5_000,
                Decimal::new(15050, 2),
            )
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                Bar::try_from(proto::Bar::try_from(sample()).unwrap()).unwrap(),
                sample(),
            );
        }

        #[test]
        fn round_trip_repeating_vwap() {
            let mut builder = BarBuilder::new(Duration::from_mins(1)).unwrap();

            builder
                .update(Decimal::new(100, 0), 1, sample_time())
                .unwrap();
            builder
                .update(Decimal::new(101, 0), 2, sample_time())
                .unwrap();

            let bar = builder
                .update(
                    Decimal::new(102, 0),
                    1,
                    sample_time() + Duration::from_mins(1),
                )
                .unwrap()[0];

            assert_eq!(
                Bar::try_from(proto::Bar::try_from(bar).unwrap()).unwrap(),
                bar,
            );
        }

        #[test]
        fn reject_negative_interval() {
            assert!(matches!(
                Bar::try_from(proto::Bar {
                    interval: Some(prost_types::Duration {
                        seconds: -60,
                        nanos: 0,
                    }),
                    ..proto::Bar::try_from(sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::InvalidDuration(_),
            ));
        }

        #[test]
        fn reject_missing_interval() {
            assert_eq!(
                Bar::try_from(proto::Bar {
                    interval: None,
                    ..proto::Bar::try_from(sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("interval"),
            );
        }

        #[test]
        fn reject_missing_opened_at() {
            assert_eq!(
                Bar::try_from(proto::Bar {
                    opened_at: None,
                    ..proto::Bar::try_from(sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("opened_at"),
            );
        }

        #[test]
        fn reject_missing_close() {
            assert_eq!(
                Bar::try_from(proto::Bar {
                    close: None,
                    ..proto::Bar::try_from(sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("close"),
            );
        }

        #[test]
        fn reject_missing_vwap() {
            assert_eq!(
                Bar::try_from(proto::Bar {
                    vwap: None,
                    ..proto::Bar::try_from(sample()).unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("vwap"),
            );
        }
    }

    mod market_depth_level {
        use super::*;

        #[test]
        fn round_trip_with_market_maker() {
            let level = MarketDepthLevel::new(Decimal::new(15010, 2), 200, Some("ARCA".into()));

            assert_eq!(
                MarketDepthLevel::try_from(proto::MarketDepthLevel::try_from(&level).unwrap())
                    .unwrap(),
                level,
            );
        }

        #[test]
        fn round_trip_without_market_maker() {
            let level = MarketDepthLevel::new(Decimal::new(15005, 2), 300, None);

            assert_eq!(
                MarketDepthLevel::try_from(proto::MarketDepthLevel::try_from(&level).unwrap())
                    .unwrap(),
                level,
            );
        }

        #[test]
        fn reject_missing_price() {
            assert_eq!(
                MarketDepthLevel::try_from(proto::MarketDepthLevel {
                    price: None,
                    size: 100,
                    market_maker: None,
                })
                .unwrap_err(),
                DecodeError::MissingField("price"),
            );
        }
    }

    mod market_depth {
        use super::*;

        #[test]
        fn round_trip() {
            let depth = MarketDepth::new(
                vec![MarketDepthLevel::new(
                    Decimal::new(15010, 2),
                    200,
                    Some("ARCA".into()),
                )],
                vec![MarketDepthLevel::new(Decimal::new(15020, 2), 150, None)],
                sample_time(),
            );

            assert_eq!(
                MarketDepth::try_from(proto::MarketDepth::try_from(depth.clone()).unwrap())
                    .unwrap(),
                depth,
            );
        }

        #[test]
        fn round_trip_empty_book() {
            let depth = MarketDepth::new(vec![], vec![], sample_time());

            assert_eq!(
                MarketDepth::try_from(proto::MarketDepth::try_from(depth.clone()).unwrap())
                    .unwrap(),
                depth,
            );
        }

        #[test]
        fn reject_missing_time() {
            assert_eq!(
                MarketDepth::try_from(proto::MarketDepth {
                    bids: vec![],
                    asks: vec![],
                    time: None,
                })
                .unwrap_err(),
                DecodeError::MissingField("time"),
            );
        }
    }
}
