//! A client for the Interactive Brokers TWS API.

use super::{BrokerClient, BrokerError};
use crate::{
    Fundamentals, MarketData, Order, OrderFulfillment, OrderSide, OrderType, Portfolio, Position,
};
use async_trait::async_trait;
use chrono::{NaiveDate, Utc};
use core::time::Duration;
use futures::future::join_all;
use ibapi::{
    Client,
    accounts::{AccountSummaryResult, PositionUpdate, types::AccountGroup},
    contracts::{Contract, SecurityType},
    market_data::{
        MarketDataType,
        realtime::{TickType, TickTypes},
    },
    orders::{
        Action, PlaceOrder,
        order_builder::{limit_order, market_order},
    },
};
use rust_decimal::Decimal;
use tokio::time::timeout;
use tracing::{debug, warn};

const CASH_VALUE_TAG: &str = "TotalCashValue";
const MISC_STATS_TICK: &str = "165";
const IB_DIVIDENDS_TICK: &str = "456";
const INITIAL_TICK_TIMEOUT: Duration = Duration::from_secs(30);
const TICK_TIMEOUT: Duration = Duration::from_secs(5);
const DELAYED_DATA_NOTICE_CODES: [i32; 2] = [10089, 10167];

/// A broker client for the Interactive Brokers TWS API.
pub struct InteractiveBrokersBrokerClient {
    client: Client,
}

impl InteractiveBrokersBrokerClient {
    /// Creates a broker client.
    pub async fn new(address: &str, client_id: i32) -> Result<Self, BrokerError> {
        let client = Client::connect(address, client_id).await?;

        client
            .switch_market_data_type(MarketDataType::DelayedFrozen)
            .await?;

        Ok(Self { client })
    }

    // TODO Consider specifying the cash account ID directly.
    async fn fetch_cash_balance(&self) -> Result<Decimal, BrokerError> {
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

    async fn fetch_positions(&self) -> Result<Vec<Position>, BrokerError> {
        let mut subscription = self.client.positions().await?;
        let mut positions = vec![];

        while let Some(update) = subscription.next().await.transpose()? {
            match update {
                PositionUpdate::PositionEnd => break,
                PositionUpdate::Position(position) => {
                    let quantity = Decimal::try_from(position.position)?;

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
                        Decimal::try_from(position.average_cost)?,
                    ));
                }
            }
        }

        Ok(positions)
    }

    // TODO Fetch order books.
    async fn fetch_snapshot(&self, symbol: &str) -> Result<MarketData, BrokerError> {
        let mut subscription = self
            .client
            .market_data(&Contract::stock(symbol).build())
            .generic_ticks(&[MISC_STATS_TICK, IB_DIVIDENDS_TICK])
            .subscribe()
            .await?;

        let mut open = None;
        let mut high = None;
        let mut low = None;
        let mut close = None;
        let mut last = None;
        let mut volume = None;
        let mut bid = None;
        let mut ask = None;
        let mut bid_size = None;
        let mut ask_size = None;
        let mut average_volume = None;
        let mut thirteen_week_high = None;
        let mut thirteen_week_low = None;
        let mut twenty_six_week_high = None;
        let mut twenty_six_week_low = None;
        let mut fifty_two_week_high = None;
        let mut fifty_two_week_low = None;
        let mut fundamentals = Fundamentals::new();
        let mut tick_timeout = INITIAL_TICK_TIMEOUT;

        // TODO Store subscription data to a database instead of a one-shot
        // subscription.
        while let Some(tick) = (match timeout(tick_timeout, subscription.next()).await {
            Err(_) if tick_timeout != INITIAL_TICK_TIMEOUT => Ok(None),
            result => result,
        })?
        .transpose()?
        {
            tick_timeout = TICK_TIMEOUT;

            match tick {
                TickTypes::Price(tick) if tick.price > 0.0 => {
                    let price = Decimal::try_from(tick.price)?;

                    match tick.tick_type {
                        TickType::Open | TickType::DelayedOpen => open = Some(price),
                        TickType::High | TickType::DelayedHigh => high = Some(price),
                        TickType::Low | TickType::DelayedLow => low = Some(price),
                        TickType::Close | TickType::DelayedClose => close = Some(price),
                        TickType::Last | TickType::DelayedLast => last = Some(price),
                        TickType::Bid | TickType::DelayedBid => bid = Some(price),
                        TickType::Ask | TickType::DelayedAsk => ask = Some(price),
                        TickType::High13Week => thirteen_week_high = Some(price),
                        TickType::Low13Week => thirteen_week_low = Some(price),
                        TickType::High26Week => twenty_six_week_high = Some(price),
                        TickType::Low26Week => twenty_six_week_low = Some(price),
                        TickType::High52Week => fifty_two_week_high = Some(price),
                        TickType::Low52Week => fifty_two_week_low = Some(price),
                        _ => {}
                    }
                }
                TickTypes::Size(tick) => match tick.tick_type {
                    TickType::Volume | TickType::DelayedVolume => volume = Some(tick.size as u64),
                    TickType::BidSize | TickType::DelayedBidSize => {
                        bid_size = Some(tick.size as u64)
                    }
                    TickType::AskSize | TickType::DelayedAskSize => {
                        ask_size = Some(tick.size as u64)
                    }
                    TickType::AvgVolume => average_volume = Some(tick.size as u64),
                    _ => {}
                },
                TickTypes::PriceSize(tick) if tick.price > 0.0 => {
                    let price = Decimal::try_from(tick.price)?;

                    match tick.price_tick_type {
                        TickType::Open | TickType::DelayedOpen => open = Some(price),
                        TickType::High | TickType::DelayedHigh => high = Some(price),
                        TickType::Low | TickType::DelayedLow => low = Some(price),
                        TickType::Close | TickType::DelayedClose => close = Some(price),
                        TickType::Last | TickType::DelayedLast => last = Some(price),
                        TickType::Bid | TickType::DelayedBid => bid = Some(price),
                        TickType::Ask | TickType::DelayedAsk => ask = Some(price),
                        TickType::High13Week => thirteen_week_high = Some(price),
                        TickType::Low13Week => thirteen_week_low = Some(price),
                        TickType::High26Week => twenty_six_week_high = Some(price),
                        TickType::Low26Week => twenty_six_week_low = Some(price),
                        TickType::High52Week => fifty_two_week_high = Some(price),
                        TickType::Low52Week => fifty_two_week_low = Some(price),
                        _ => {}
                    }

                    match tick.size_tick_type {
                        TickType::BidSize | TickType::DelayedBidSize => {
                            bid_size = Some(tick.size as u64)
                        }
                        TickType::AskSize | TickType::DelayedAskSize => {
                            ask_size = Some(tick.size as u64)
                        }
                        _ => {}
                    }
                }
                TickTypes::String(tick) => {
                    if tick.tick_type == TickType::IbDividends {
                        let mut fields = tick.value.split(',');

                        fundamentals = fundamentals
                            .with_trailing_dividend(
                                fields.next().and_then(|value| value.parse().ok()),
                            )
                            .with_forward_dividend(
                                fields.next().and_then(|value| value.parse().ok()),
                            )
                            .with_next_dividend_date(
                                fields.next().and_then(|value| {
                                    NaiveDate::parse_from_str(value, "%Y%m%d").ok()
                                }),
                            )
                            .with_next_dividend(fields.next().and_then(|value| value.parse().ok()));
                    }
                }
                TickTypes::SnapshotEnd => break,
                TickTypes::Notice(notice)
                    if notice.is_warning()
                        || notice.is_system_message()
                        || DELAYED_DATA_NOTICE_CODES.contains(&notice.code) =>
                {
                    warn!(
                        code = notice.code,
                        message = notice.message.as_str(),
                        "market data warning",
                    );
                }
                TickTypes::Notice(notice) => {
                    return Err(BrokerError::Other(format!(
                        "market data error {}: {}",
                        notice.code, notice.message,
                    )));
                }
                TickTypes::EFP(_)
                | TickTypes::Generic(_)
                | TickTypes::OptionComputation(_)
                | TickTypes::Price(_)
                | TickTypes::PriceSize(_)
                | TickTypes::RequestParameters(_) => {}
            }
        }

        subscription.cancel().await;

        Ok(MarketData::new(symbol.to_owned(), Utc::now())
            .with_open(open)
            .with_high(high)
            .with_low(low)
            .with_close(close)
            .with_last(last)
            .with_volume(volume)
            .with_fundamentals(Some(fundamentals))
            .with_bid(bid)
            .with_ask(ask)
            .with_bid_size(bid_size)
            .with_ask_size(ask_size)
            .with_average_volume(average_volume)
            .with_thirteen_week_high(thirteen_week_high)
            .with_thirteen_week_low(thirteen_week_low)
            .with_twenty_six_week_high(twenty_six_week_high)
            .with_twenty_six_week_low(twenty_six_week_low)
            .with_fifty_two_week_high(fifty_two_week_high)
            .with_fifty_two_week_low(fifty_two_week_low))
    }
}

#[async_trait]
impl BrokerClient for InteractiveBrokersBrokerClient {
    async fn portfolio(&self) -> Result<Portfolio, BrokerError> {
        debug!("fetching portfolio");

        Ok(Portfolio::new(
            self.fetch_cash_balance().await?,
            self.fetch_positions().await?,
        ))
    }

    async fn market_data(&self, symbols: &[String]) -> Result<Vec<MarketData>, BrokerError> {
        join_all(symbols.iter().map(|symbol| async move {
            debug!(symbol, "fetching market data");
            self.fetch_snapshot(symbol).await
        }))
        .await
        .into_iter()
        .collect()
    }

    async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerError> {
        debug!(side = %order.side(), symbol = order.symbol(), "submitting order");

        let quantity = order
            .quantity()
            .try_into()
            .map_err(|error| BrokerError::OrderRejected(format!("invalid quantity: {error}")))?;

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
                            BrokerError::OrderRejected(format!("invalid limit price: {error}"))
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
                        return Ok(OrderFulfillment::new(Decimal::try_from(
                            status.average_fill_price,
                        )?));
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

        Err(BrokerError::Other(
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

impl From<ibapi::Error> for BrokerError {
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

    fn parse_dividends(dividends: &str) -> Fundamentals {
        let mut fields = dividends.split(',');

        Fundamentals::new()
            .with_trailing_dividend(fields.next().and_then(|value| value.parse().ok()))
            .with_forward_dividend(fields.next().and_then(|value| value.parse().ok()))
            .with_next_dividend_date(
                fields
                    .next()
                    .and_then(|value| NaiveDate::parse_from_str(value, "%Y%m%d").ok()),
            )
            .with_next_dividend(fields.next().and_then(|value| value.parse().ok()))
    }

    #[test]
    fn parse_dividends_with_all_fields() {
        let fundamentals = parse_dividends("0.96,1.00,20250220,0.25");

        assert_eq!(fundamentals.trailing_dividend(), Some(Decimal::new(96, 2)));
        assert_eq!(fundamentals.forward_dividend(), Some(Decimal::new(100, 2)));
        assert_eq!(
            fundamentals.next_dividend_date(),
            Some(NaiveDate::from_ymd_opt(2025, 2, 20).unwrap())
        );
        assert_eq!(fundamentals.next_dividend(), Some(Decimal::new(25, 2)));
    }

    #[test]
    fn parse_dividends_with_partial_fields() {
        let fundamentals = parse_dividends("0.96,1.00");

        assert_eq!(fundamentals.trailing_dividend(), Some(Decimal::new(96, 2)));
        assert_eq!(fundamentals.forward_dividend(), Some(Decimal::new(100, 2)));
        assert!(fundamentals.next_dividend_date().is_none());
        assert!(fundamentals.next_dividend().is_none());
    }

    #[test]
    fn parse_dividends_from_empty_string() {
        assert!(parse_dividends("").trailing_dividend().is_none());
    }

    #[test]
    fn parse_dividends_preserve_existing_fields() {
        let mut fields = "0.96,1.00,20250220,0.25".split(',');

        let fundamentals = Fundamentals::new()
            .with_beta(Some(Decimal::new(120, 2)))
            .with_trailing_dividend(fields.next().and_then(|value| value.parse().ok()))
            .with_forward_dividend(fields.next().and_then(|value| value.parse().ok()))
            .with_next_dividend_date(
                fields
                    .next()
                    .and_then(|value| NaiveDate::parse_from_str(value, "%Y%m%d").ok()),
            )
            .with_next_dividend(fields.next().and_then(|value| value.parse().ok()));

        assert_eq!(fundamentals.trailing_dividend(), Some(Decimal::new(96, 2)));
        assert_eq!(fundamentals.beta(), Some(Decimal::new(120, 2)));
    }

    #[cfg(feature = "integration")]
    mod integration {
        use super::*;

        const GATEWAY_ADDRESS: &str = "127.0.0.1:4002";

        async fn create_client(client_id: i32) -> InteractiveBrokersBrokerClient {
            InteractiveBrokersBrokerClient::new(GATEWAY_ADDRESS, client_id)
                .await
                .expect("failed to connect to IB Gateway")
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
        async fn fetch_market_data_for_single_stock() {
            let client = create_client(102).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);
            assert_eq!(data[0].symbol(), "AAPL");
            assert!(data[0].last().or(data[0].close()).is_some());
        }

        #[tokio::test]
        async fn fetch_market_data_for_multiple_stocks() {
            let client = create_client(103).await;
            let data = client
                .market_data(&["AAPL".into(), "MSFT".into(), "GOOG".into()])
                .await
                .unwrap();

            assert!(data.len() >= 2);

            for datum in &data {
                assert!(datum.last().or(datum.close()).is_some());
            }
        }

        #[tokio::test]
        async fn fetch_market_data_with_week_ranges() {
            let client = create_client(104).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);

            let datum = &data[0];

            assert!(datum.thirteen_week_high().is_some());
            assert!(datum.thirteen_week_low().is_some());
            assert!(datum.twenty_six_week_high().is_some());
            assert!(datum.twenty_six_week_low().is_some());
            assert!(datum.fifty_two_week_high().is_some());
            assert!(datum.fifty_two_week_low().is_some());
            assert!(datum.fifty_two_week_high().unwrap() >= datum.fifty_two_week_low().unwrap());
        }

        #[tokio::test]
        async fn fetch_market_data_with_average_volume() {
            let client = create_client(105).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);
            assert!(data[0].average_volume().is_some());
            assert!(data[0].average_volume().unwrap() > 0);
        }

        #[tokio::test]
        async fn fetch_market_data_with_dividends() {
            let client = create_client(106).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);

            let fundamentals = data[0].fundamentals().unwrap();

            assert!(fundamentals.trailing_dividend().is_some());
            assert!(fundamentals.trailing_dividend().unwrap() > Decimal::ZERO);
        }
    }
}
