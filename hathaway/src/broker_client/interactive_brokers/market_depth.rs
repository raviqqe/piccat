use super::notice::process_notice;
use crate::{
    MarketDepthOperation, MarketDepthSide, MarketDepthUpdate,
    broker_client::{BrokerClientError, MarketDepthStream},
};
use chrono::{DateTime, Utc};
use futures::stream;
use ibapi::{
    market_data::realtime::{MarketDepth, MarketDepthL2, MarketDepths},
    subscriptions::Subscription,
};
use rust_decimal::Decimal;

pub fn market_depth_stream(subscription: Subscription<MarketDepths>) -> MarketDepthStream {
    Box::pin(stream::unfold(
        subscription,
        |mut subscription| async move {
            Some((
                loop {
                    match subscription.next().await? {
                        Ok(depths) => match convert_depths(depths) {
                            Ok(Some(update)) => break Ok(update),
                            Ok(None) => continue,
                            Err(error) => break Err(error),
                        },
                        Err(error) => break Err(error.into()),
                    }
                },
                subscription,
            ))
        },
    ))
}

fn convert_depths(depths: MarketDepths) -> Result<Option<MarketDepthUpdate>, BrokerClientError> {
    let now = Utc::now();

    Ok(match depths {
        MarketDepths::MarketDepth(depth) => Some(convert_market_depth(depth, now)?),
        MarketDepths::MarketDepthL2(depth) => Some(convert_market_depth_l2(depth, now)?),
        MarketDepths::Notice(notice) => {
            process_notice(&notice, "market depth")?;
            None
        }
    })
}

fn convert_market_depth(
    depth: MarketDepth,
    time: DateTime<Utc>,
) -> Result<MarketDepthUpdate, BrokerClientError> {
    Ok(MarketDepthUpdate::new(
        depth.side.try_into()?,
        depth.operation.try_into()?,
        depth.position.try_into()?,
        depth.price.try_into()?,
        Decimal::try_from(depth.size)?.try_into()?,
        None,
        time,
    ))
}

fn convert_market_depth_l2(
    depth: MarketDepthL2,
    time: DateTime<Utc>,
) -> Result<MarketDepthUpdate, BrokerClientError> {
    Ok(MarketDepthUpdate::new(
        depth.side.try_into()?,
        depth.operation.try_into()?,
        depth.position.try_into()?,
        depth.price.try_into()?,
        Decimal::try_from(depth.size)?.try_into()?,
        Some(depth.market_maker).filter(|maker| !maker.is_empty()),
        time,
    ))
}

impl TryFrom<i32> for MarketDepthSide {
    type Error = BrokerClientError;

    fn try_from(value: i32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Ask),
            1 => Ok(Self::Bid),
            _ => Err(BrokerClientError::new(format!(
                "invalid depth side: {value}",
            ))),
        }
    }
}

impl TryFrom<i32> for MarketDepthOperation {
    type Error = BrokerClientError;

    fn try_from(value: i32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Insert),
            1 => Ok(Self::Update),
            2 => Ok(Self::Delete),
            _ => Err(BrokerClientError::new(format!(
                "invalid depth operation: {value}",
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    #[test]
    fn convert_ask_side() {
        assert_eq!(MarketDepthSide::try_from(0).unwrap(), MarketDepthSide::Ask);
    }

    #[test]
    fn convert_bid_side() {
        assert_eq!(MarketDepthSide::try_from(1).unwrap(), MarketDepthSide::Bid);
    }

    #[test]
    fn reject_unknown_side() {
        assert!(MarketDepthSide::try_from(2).is_err());
    }

    #[test]
    fn convert_operations() {
        assert_eq!(
            MarketDepthOperation::try_from(0).unwrap(),
            MarketDepthOperation::Insert,
        );
        assert_eq!(
            MarketDepthOperation::try_from(1).unwrap(),
            MarketDepthOperation::Update,
        );
        assert_eq!(
            MarketDepthOperation::try_from(2).unwrap(),
            MarketDepthOperation::Delete,
        );
    }

    #[test]
    fn reject_unknown_operation() {
        assert!(MarketDepthOperation::try_from(7).is_err());
    }

    #[test]
    fn convert_level_one_depth() {
        let update = convert_market_depth(
            MarketDepth {
                position: 3,
                operation: 0,
                side: 1,
                price: 150.5,
                size: 200.0,
            },
            sample_time(),
        )
        .unwrap();

        assert_eq!(update.side(), MarketDepthSide::Bid);
        assert_eq!(update.operation(), MarketDepthOperation::Insert);
        assert_eq!(update.index(), 3);
        assert_eq!(update.price(), Decimal::try_from(150.5).unwrap());
        assert_eq!(update.size(), 200);
        assert_eq!(update.market_maker(), None);
    }

    #[test]
    fn convert_level_two_depth_with_market_maker() {
        let update = convert_market_depth_l2(
            MarketDepthL2 {
                position: 0,
                market_maker: "ARCA".into(),
                operation: 1,
                side: 0,
                price: 150.25,
                size: 100.0,
                smart_depth: false,
            },
            sample_time(),
        )
        .unwrap();

        assert_eq!(update.side(), MarketDepthSide::Ask);
        assert_eq!(update.operation(), MarketDepthOperation::Update);
        assert_eq!(update.market_maker(), Some("ARCA"));
    }

    #[test]
    fn drop_empty_market_maker() {
        let update = convert_market_depth_l2(
            MarketDepthL2 {
                position: 0,
                market_maker: String::new(),
                operation: 0,
                side: 0,
                price: 150.0,
                size: 50.0,
                smart_depth: true,
            },
            sample_time(),
        )
        .unwrap();

        assert_eq!(update.market_maker(), None);
    }
}
