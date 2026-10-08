use super::notice::process_notice;
use crate::external_broker_client::{ExternalBrokerClientError, MarketDepthStream};
use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use ibapi::{
    market_data::realtime::{MarketDepth, MarketDepthL2, MarketDepths},
    subscriptions::{Subscription, SubscriptionItem},
};
use mafty::{MarketDepthEvent, MarketDepthOperation, MarketDepthSide, MarketDepthUpdate};
use rust_decimal::Decimal;

pub fn market_depth_stream(subscription: Subscription<MarketDepths>) -> MarketDepthStream {
    Box::pin(stream::unfold(
        subscription,
        |mut subscription| async move {
            Some((
                loop {
                    break match subscription.next().await? {
                        Ok(SubscriptionItem::Data(depths)) => convert_depths(depths),
                        Ok(SubscriptionItem::Notice(notice)) => {
                            match process_notice(&notice, "market depth") {
                                Ok(()) => continue,
                                Err(error) => Err(error),
                            }
                        }
                        Err(error) => Err(error.into()),
                    };
                },
                subscription,
            ))
        },
    ))
}

fn convert_depths(depths: MarketDepths) -> Result<MarketDepthEvent, ExternalBrokerClientError> {
    let now = Utc::now();

    Ok(match depths {
        MarketDepths::MarketDepth(depth) => {
            MarketDepthEvent::Update(convert_market_depth(depth, now)?)
        }
        MarketDepths::MarketDepthL2(depth) => {
            MarketDepthEvent::Update(convert_market_depth_l2(depth, now)?)
        }
        MarketDepths::Reset => MarketDepthEvent::Reset(now),
    })
}

fn convert_market_depth(
    depth: MarketDepth,
    time: DateTime<Utc>,
) -> Result<MarketDepthUpdate, ExternalBrokerClientError> {
    Ok(MarketDepthUpdate::new(
        decode_market_depth_side(depth.side)?,
        decode_market_depth_operation(depth.operation)?,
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
) -> Result<MarketDepthUpdate, ExternalBrokerClientError> {
    Ok(MarketDepthUpdate::new(
        decode_market_depth_side(depth.side)?,
        decode_market_depth_operation(depth.operation)?,
        depth.position.try_into()?,
        depth.price.try_into()?,
        Decimal::try_from(depth.size)?.try_into()?,
        Some(depth.market_maker).filter(|maker| !maker.is_empty()),
        time,
    ))
}

fn decode_market_depth_side(value: i32) -> Result<MarketDepthSide, ExternalBrokerClientError> {
    match value {
        0 => Ok(MarketDepthSide::Ask),
        1 => Ok(MarketDepthSide::Bid),
        _ => Err(ExternalBrokerClientError::new(format!(
            "invalid depth side: {value}"
        ))),
    }
}

fn decode_market_depth_operation(
    value: i32,
) -> Result<MarketDepthOperation, ExternalBrokerClientError> {
    match value {
        0 => Ok(MarketDepthOperation::Insert),
        1 => Ok(MarketDepthOperation::Update),
        2 => Ok(MarketDepthOperation::Delete),
        _ => Err(ExternalBrokerClientError::new(format!(
            "invalid depth operation: {value}"
        ))),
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
        assert_eq!(decode_market_depth_side(0).unwrap(), MarketDepthSide::Ask);
    }

    #[test]
    fn convert_bid_side() {
        assert_eq!(decode_market_depth_side(1).unwrap(), MarketDepthSide::Bid);
    }

    #[test]
    fn reject_unknown_side() {
        assert!(decode_market_depth_side(2).is_err());
    }

    #[test]
    fn convert_operations() {
        assert_eq!(
            decode_market_depth_operation(0).unwrap(),
            MarketDepthOperation::Insert,
        );
        assert_eq!(
            decode_market_depth_operation(1).unwrap(),
            MarketDepthOperation::Update,
        );
        assert_eq!(
            decode_market_depth_operation(2).unwrap(),
            MarketDepthOperation::Delete,
        );
    }

    #[test]
    fn reject_unknown_operation() {
        assert!(decode_market_depth_operation(7).is_err());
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

    #[test]
    fn convert_reset() {
        assert!(matches!(
            convert_depths(MarketDepths::Reset).unwrap(),
            MarketDepthEvent::Reset(_),
        ));
    }
}
