//! A broker client for the Interactive Brokers TWS API.

use super::{BrokerClient, BrokerClientError};
use crate::{
    Order, OrderFulfillment, OrderSide, OrderType, Portfolio, Position, Tick,
    TickType as DomainTickType, TickValue,
};
use async_trait::async_trait;
use chrono::Utc;
use core::pin::Pin;
use futures::{Stream, StreamExt, stream};
use ibapi::{
    Client,
    accounts::{AccountSummaryResult, PositionUpdate, types::AccountGroup},
    contracts::{Contract, SecurityType},
    market_data::realtime::{TickType, TickTypes},
    orders::{
        Action, PlaceOrder,
        order_builder::{limit_order, market_order},
    },
};
use rust_decimal::Decimal;
use tracing::{debug, warn};

const CASH_VALUE_TAG: &str = "TotalCashValue";
const MISC_STATS_TICK: &str = "165";
const IB_DIVIDENDS_TICK: &str = "456";
const DELAYED_DATA_NOTICE_CODES: [i32; 2] = [10089, 10167];

/// A broker client for the Interactive Brokers TWS API.
pub struct InteractiveBrokersBrokerClient {
    client: Client,
}

impl InteractiveBrokersBrokerClient {
    /// Creates a broker client.
    pub async fn new(address: &str, client_id: i32) -> Result<Self, BrokerClientError> {
        Ok(Self {
            client: Client::connect(address, client_id).await?,
        })
    }

    async fn fetch_cash_balance(&self) -> Result<Decimal, BrokerClientError> {
        let mut subscription = self
            .client
            .account_summary(&AccountGroup::from("All"), &[CASH_VALUE_TAG])
            .await?;
        let mut cash = Decimal::ZERO;

        while let Some(result) = subscription.next().await.transpose()? {
            match result {
                AccountSummaryResult::Summary(summary)
                    if summary.tag.as_str() == CASH_VALUE_TAG =>
                {
                    cash += summary.value.parse::<Decimal>()?;
                }
                AccountSummaryResult::Summary(_) => {}
                AccountSummaryResult::End => break,
            }
        }

        Ok(cash)
    }

    async fn fetch_positions(&self) -> Result<Vec<Position>, BrokerClientError> {
        let mut subscription = self.client.positions().await?;
        let mut positions = vec![];

        while let Some(update) = subscription.next().await.transpose()? {
            match update {
                PositionUpdate::PositionEnd => break,
                PositionUpdate::Position(position) => {
                    let quantity = position.position.try_into()?;

                    if position.contract.security_type != SecurityType::Stock {
                        warn!(
                            symbol = position.contract.symbol.as_str(),
                            security_type = ?position.contract.security_type,
                            "skipping unsupported security type",
                        );
                        continue;
                    }

                    positions.push(Position::new(
                        position.contract.symbol.to_string(),
                        quantity,
                        position.average_cost.try_into()?,
                    ));
                }
            }
        }

        Ok(positions)
    }

    fn convert_ticks(types: TickTypes) -> Result<Vec<Tick>, BrokerClientError> {
        macro_rules! try_tick_type {
            ($type:expr) => {
                match $type.try_into() {
                    Ok(tick_type) => tick_type,
                    Err(TickTypeError::Unsupported(tick_type)) => {
                        warn!(?tick_type, "skipping unsupported tick type");
                        return Ok(vec![]);
                    }
                    Err(error) => return Err(error.into()),
                }
            };
        }

        let now = Utc::now();
        let mut ticks = vec![];

        match types {
            TickTypes::Price(tick) if tick.price > 0.0 => {
                ticks.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    TickValue::Price(tick.price.try_into()?),
                    now,
                ));
            }
            TickTypes::Size(tick) => {
                ticks.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    TickValue::Size(Decimal::from(tick.size as i64)),
                    now,
                ));
            }
            TickTypes::PriceSize(tick) if tick.price > 0.0 => {
                ticks.push(Tick::new(
                    try_tick_type!(tick.price_tick_type),
                    TickValue::Price(tick.price.try_into()?),
                    now,
                ));

                ticks.push(Tick::new(
                    try_tick_type!(tick.size_tick_type),
                    TickValue::Size(tick.size.try_into()?),
                    now,
                ));
            }
            TickTypes::Notice(notice)
                if notice.is_cancellation()
                    || notice.is_system_message()
                    || notice.is_warning()
                    || DELAYED_DATA_NOTICE_CODES.contains(&notice.code) =>
            {
                warn!(
                    code = notice.code,
                    message = notice.message.as_str(),
                    "market data warning",
                );
            }
            TickTypes::Notice(notice) if notice.is_error() => {
                return Err(BrokerClientError::Other(format!(
                    "market data error {}: {}",
                    notice.code, notice.message,
                )));
            }
            TickTypes::Notice(notice) => {
                warn!(
                    code = notice.code,
                    message = notice.message.as_str(),
                    "market data notice",
                );
            }
            TickTypes::Price(_)
            | TickTypes::PriceSize(_)
            | TickTypes::String(_)
            | TickTypes::EFP(_)
            | TickTypes::Generic(_)
            | TickTypes::OptionComputation(_)
            | TickTypes::SnapshotEnd
            | TickTypes::RequestParameters(_) => {}
        }

        Ok(ticks)
    }
}

#[derive(Debug, PartialEq)]
pub enum TickTypeError {
    Delayed(TickType),
    Unsupported(TickType),
}

impl From<TickTypeError> for BrokerClientError {
    fn from(error: TickTypeError) -> Self {
        match error {
            TickTypeError::Delayed(tick_type) => {
                Self::Other(format!("delayed tick type: {tick_type:?}"))
            }
            TickTypeError::Unsupported(tick_type) => {
                Self::Other(format!("unsupported tick type: {tick_type:?}"))
            }
        }
    }
}

impl TryFrom<TickType> for DomainTickType {
    type Error = TickTypeError;

    fn try_from(tick_type: TickType) -> Result<Self, Self::Error> {
        match tick_type {
            TickType::Open => Ok(Self::Open),
            TickType::High => Ok(Self::High),
            TickType::Low => Ok(Self::Low),
            TickType::Close => Ok(Self::Close),
            TickType::Last => Ok(Self::Last),
            TickType::Bid => Ok(Self::Bid),
            TickType::Ask => Ok(Self::Ask),
            TickType::High13Week => Ok(Self::ThirteenWeekHigh),
            TickType::Low13Week => Ok(Self::ThirteenWeekLow),
            TickType::High26Week => Ok(Self::TwentySixWeekHigh),
            TickType::Low26Week => Ok(Self::TwentySixWeekLow),
            TickType::High52Week => Ok(Self::FiftyTwoWeekHigh),
            TickType::Low52Week => Ok(Self::FiftyTwoWeekLow),
            TickType::Volume => Ok(Self::Volume),
            TickType::BidSize => Ok(Self::Bid),
            TickType::AskSize => Ok(Self::Ask),
            TickType::LastSize => Ok(Self::Last),
            TickType::AvgVolume => Ok(Self::AverageVolume),
            TickType::DelayedOpen
            | TickType::DelayedHigh
            | TickType::DelayedLow
            | TickType::DelayedClose
            | TickType::DelayedLast
            | TickType::DelayedBid
            | TickType::DelayedAsk
            | TickType::DelayedVolume
            | TickType::DelayedBidSize
            | TickType::DelayedAskSize
            | TickType::DelayedLastSize
            | TickType::DelayedBidOption
            | TickType::DelayedAskOption
            | TickType::DelayedLastOption
            | TickType::DelayedModelOption
            | TickType::DelayedLastTimestamp
            | TickType::DelayedHalted
            | TickType::DelayedYieldBid
            | TickType::DelayedYieldAsk => Err(TickTypeError::Delayed(tick_type)),
            _ => Err(TickTypeError::Unsupported(tick_type)),
        }
    }
}

#[async_trait]
impl BrokerClient for InteractiveBrokersBrokerClient {
    async fn portfolio(&self) -> Result<Portfolio, BrokerClientError> {
        debug!("fetching portfolio");

        Ok(Portfolio::new(
            self.fetch_cash_balance().await?,
            self.fetch_positions().await?,
        ))
    }

    async fn subscribe_market_data(
        &self,
        symbol: &str,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<Tick, BrokerClientError>> + Send>>,
        BrokerClientError,
    > {
        debug!(symbol, "subscribing to market data");

        Ok(Box::pin(
            stream::unfold(
                self.client
                    .market_data(&Contract::stock(symbol).build())
                    .generic_ticks(&[MISC_STATS_TICK, IB_DIVIDENDS_TICK])
                    .subscribe()
                    .await?,
                |mut subscription| async move {
                    match subscription.next().await {
                        Some(Ok(types)) => Some((
                            match Self::convert_ticks(types) {
                                Ok(ticks) => ticks.into_iter().map(Ok).collect(),
                                Err(error) => vec![Err(error)],
                            },
                            subscription,
                        )),
                        Some(Err(error)) => Some((vec![Err(error.into())], subscription)),
                        None => None,
                    }
                },
            )
            .flat_map(stream::iter),
        ))
    }

    async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerClientError> {
        debug!(side = %order.side(), symbol = order.symbol(), "submitting order");

        let quantity = order.quantity().try_into().map_err(|error| {
            BrokerClientError::OrderRejected(format!("invalid quantity: {error}"))
        })?;

        let order_id = self.client.next_order_id();
        let mut subscription = self
            .client
            .place_order(
                order_id,
                &Contract::stock(order.symbol()).build(),
                &match order.r#type() {
                    OrderType::Limit { price } => limit_order(
                        order.side().into(),
                        quantity,
                        price.try_into().map_err(|error| {
                            BrokerClientError::OrderRejected(format!(
                                "invalid limit price: {error}"
                            ))
                        })?,
                    ),
                    OrderType::Market => market_order(order.side().into(), quantity),
                },
            )
            .await?;

        while let Some(update) = subscription.next().await.transpose()? {
            match update {
                PlaceOrder::OrderStatus(status) => {
                    debug!(
                        order_id,
                        status = status.status.as_str(),
                        filled = status.filled,
                        "order status",
                    );

                    if status.status == "Filled" {
                        return Ok(OrderFulfillment::new(status.average_fill_price.try_into()?));
                    }
                }
                PlaceOrder::Message(notice) => {
                    if notice.code >= 2100 {
                        warn!(
                            code = notice.code,
                            message = notice.message.as_str(),
                            "order notice"
                        );
                    }
                }
                PlaceOrder::CommissionReport(_)
                | PlaceOrder::ExecutionData(_)
                | PlaceOrder::OpenOrder(_) => {}
            }
        }

        Err(BrokerClientError::Other(
            "order completed without a fill price".into(),
        ))
    }
}

impl From<OrderSide> for Action {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => Self::Buy,
            OrderSide::Sell => Self::Sell,
        }
    }
}

impl From<ibapi::Error> for BrokerClientError {
    fn from(error: ibapi::Error) -> Self {
        match &error {
            ibapi::Error::ConnectionFailed | ibapi::Error::ConnectionReset => {
                Self::Connection(error.to_string())
            }
            ibapi::Error::AlreadySubscribed
            | ibapi::Error::Cancelled
            | ibapi::Error::EndOfStream
            | ibapi::Error::FromUtf8(_)
            | ibapi::Error::InvalidArgument(_)
            | ibapi::Error::Io(_)
            | ibapi::Error::Message(_, _)
            | ibapi::Error::NotImplemented
            | ibapi::Error::Parse(_, _, _)
            | ibapi::Error::ParseInt(_)
            | ibapi::Error::ParseTime(_)
            | ibapi::Error::Poison(_)
            | ibapi::Error::ServerVersion(_, _, _)
            | ibapi::Error::Shutdown
            | ibapi::Error::Simple(_)
            | ibapi::Error::UnexpectedEndOfStream
            | ibapi::Error::UnexpectedResponse(_)
            | _ => Self::Other(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn convert_buy_side() {
        assert!(matches!(Into::<Action>::into(OrderSide::Buy), Action::Buy));
    }

    #[test]
    fn convert_sell_side() {
        assert!(matches!(
            Into::<Action>::into(OrderSide::Sell),
            Action::Sell
        ));
    }

    #[test]
    fn convert_price_tick() {
        assert_eq!(TickType::Open.try_into(), Ok(DomainTickType::Open),);
    }

    #[test]
    fn convert_size_tick() {
        assert_eq!(TickType::Volume.try_into(), Ok(DomainTickType::Volume),);
        assert_eq!(
            TickType::AvgVolume.try_into(),
            Ok(DomainTickType::AverageVolume),
        );
        assert_eq!(TickType::LastSize.try_into(), Ok(DomainTickType::Last),);
    }

    #[test]
    fn reject_delayed_tick() {
        assert!(DomainTickType::try_from(TickType::DelayedOpen).is_err());
    }

    #[test]
    fn reject_unknown_tick() {
        assert!(DomainTickType::try_from(TickType::Halted).is_err());
    }

    #[cfg(feature = "integration")]
    mod integration {
        use super::*;
        use core::time::Duration;
        use futures::StreamExt;
        use tokio::time::timeout;

        const GATEWAY_ADDRESS: &str = "127.0.0.1:4002";

        async fn create_client(client_id: i32) -> InteractiveBrokersBrokerClient {
            InteractiveBrokersBrokerClient::new(GATEWAY_ADDRESS, client_id)
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn connect() {
            create_client(100).await;
        }

        #[tokio::test]
        async fn fetch_portfolio() {
            let client = create_client(101).await;
            let portfolio = client.portfolio().await.unwrap();

            assert!(portfolio.cash() >= Decimal::ZERO);
        }

        #[tokio::test]
        async fn subscribe_market_data_stream() {
            let client = create_client(102).await;
            let mut stream = client.subscribe_market_data("AAPL").await.unwrap();

            let tick = timeout(Duration::from_secs(30), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();

            assert!(tick.value().decimal() > Decimal::ZERO);
        }
    }
}
