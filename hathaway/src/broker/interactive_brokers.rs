//! A client for the Interactive Brokers TWS API.

// spell-checker: ignore forex apenorm ttmepsxclx mktcap nhig nlow revchngyr
// spell-checker: ignore ttmroe ttmroic qtotd qcurratio ttmnpmgn ttmgrosmgn
// spell-checker: ignore ttmfcfshr

use super::BrokerError;
use crate::{
    Fundamentals, MarketData, Order, OrderFulfillment, OrderSide, OrderType, Portfolio, Position,
    broker::BrokerClient,
};
use async_trait::async_trait;
use chrono::Utc;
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
const FUNDAMENTAL_RATIOS_TICK: &str = "258";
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

        // TODO Use live data.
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
            .generic_ticks(&[MISC_STATS_TICK, FUNDAMENTAL_RATIOS_TICK, IB_DIVIDENDS_TICK])
            .subscribe()
            .await?;

        let mut open = Decimal::ZERO;
        let mut high = Decimal::ZERO;
        let mut low = Decimal::ZERO;
        let mut close = Decimal::ZERO;
        let mut volume = 0;
        let mut bid = None;
        let mut ask = None;
        let mut bid_size = None;
        let mut ask_size = None;
        let mut average_volume = None;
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
                        TickType::Open | TickType::DelayedOpen => open = price,
                        TickType::High | TickType::DelayedHigh => high = price,
                        TickType::Low | TickType::DelayedLow => low = price,
                        TickType::Close
                        | TickType::Last
                        | TickType::DelayedClose
                        | TickType::DelayedLast => close = price,
                        TickType::Bid | TickType::DelayedBid => bid = Some(price),
                        TickType::Ask | TickType::DelayedAsk => ask = Some(price),
                        TickType::High52Week => {
                            fundamentals = fundamentals.with_fifty_two_week_high(Some(price))
                        }
                        TickType::Low52Week => {
                            fundamentals = fundamentals.with_fifty_two_week_low(Some(price))
                        }
                        _ => {}
                    }
                }
                TickTypes::Size(tick) => match tick.tick_type {
                    TickType::Volume | TickType::DelayedVolume => volume = tick.size as u64,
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
                        TickType::Open | TickType::DelayedOpen => open = price,
                        TickType::High | TickType::DelayedHigh => high = price,
                        TickType::Low | TickType::DelayedLow => low = price,
                        TickType::Close
                        | TickType::Last
                        | TickType::DelayedClose
                        | TickType::DelayedLast => close = price,
                        TickType::Bid | TickType::DelayedBid => bid = Some(price),
                        TickType::Ask | TickType::DelayedAsk => ask = Some(price),
                        TickType::High52Week => {
                            fundamentals = fundamentals.with_fifty_two_week_high(Some(price))
                        }
                        TickType::Low52Week => {
                            fundamentals = fundamentals.with_fifty_two_week_low(Some(price))
                        }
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
                TickTypes::String(tick) => match tick.tick_type {
                    TickType::FundamentalRatios => {
                        fundamentals = Self::parse_fundamental_ratios(&tick.value, fundamentals);
                    }
                    TickType::IbDividends => {
                        fundamentals = fundamentals
                            .with_dividend_yield(Self::parse_dividend_yield(&tick.value, close));
                    }
                    _ => {}
                },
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

        Ok(MarketData::new(
            symbol.to_owned(),
            open,
            high,
            low,
            close,
            volume,
            Utc::now(),
            Some(fundamentals),
        )
        .with_bid(bid)
        .with_ask(ask)
        .with_bid_size(bid_size)
        .with_ask_size(ask_size)
        .with_average_volume(average_volume))
    }

    fn parse_fundamental_ratios(ratios: &str, mut fundamentals: Fundamentals) -> Fundamentals {
        for pair in ratios.split(';') {
            let Some((key, value)) = pair.split_once('=') else {
                continue;
            };

            let value = value.parse::<Decimal>().ok();

            fundamentals = match key {
                "APENORM" => fundamentals.with_pe_ratio(value),
                "TTMEPSXCLX" => fundamentals.with_eps(value),
                "MKTCAP" => fundamentals.with_market_cap(value),
                "YIELD" => fundamentals.with_dividend_yield(value),
                "BETA" => fundamentals.with_beta(value),
                "NHIG" => fundamentals.with_fifty_two_week_high(value),
                "NLOW" => fundamentals.with_fifty_two_week_low(value),
                "REVCHNGYR" => fundamentals.with_revenue_growth(value),
                "TTMROE" => fundamentals.with_roe(value),
                "TTMROIC" => fundamentals.with_roic(value),
                "PRICE2BK" => fundamentals.with_price_to_book(value),
                "QTOTD2EQ" => fundamentals.with_debt_to_equity(value),
                "QCURRATIO" => fundamentals.with_current_ratio(value),
                "TTMNPMGN" => fundamentals.with_net_profit_margin(value),
                "TTMGROSMGN" => fundamentals.with_gross_margin(value),
                "TTMFCFSHR" => fundamentals.with_free_cash_flow_per_share(value),
                _ => fundamentals,
            };
        }

        fundamentals
    }

    fn parse_dividend_yield(dividends: &str, close: Decimal) -> Option<Decimal> {
        if close.is_zero() {
            return None;
        }

        let past_year = dividends.split(',').next()?.parse::<Decimal>().ok()?;

        Some(past_year / close * Decimal::ONE_HUNDRED)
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

    #[test]
    fn parse_dividend_yield_from_ib_dividends() {
        let yield_pct = InteractiveBrokersBrokerClient::parse_dividend_yield(
            "0.96,1.00,20250220,0.25",
            Decimal::new(150, 0),
        );

        assert_eq!(yield_pct, Some(Decimal::new(96, 0) / Decimal::new(150, 0)));
    }

    #[test]
    fn parse_dividend_yield_with_zero_close() {
        assert!(
            InteractiveBrokersBrokerClient::parse_dividend_yield(
                "0.96,1.00,20250220,0.25",
                Decimal::ZERO
            )
            .is_none()
        );
    }

    #[test]
    fn parse_dividend_yield_from_empty_string() {
        assert!(
            InteractiveBrokersBrokerClient::parse_dividend_yield("", Decimal::new(150, 0))
                .is_none()
        );
    }

    #[test]
    fn parse_dividend_yield_from_invalid_string() {
        assert!(
            InteractiveBrokersBrokerClient::parse_dividend_yield("bad,data", Decimal::new(150, 0))
                .is_none()
        );
    }

    #[test]
    fn parse_fundamental_ratios_with_all_fields() {
        let fundamentals = InteractiveBrokersBrokerClient::parse_fundamental_ratios(
            "APENORM=25.5;TTMEPSXCLX=3.2;MKTCAP=12345;YIELD=1.5;BETA=1.1;\
             NHIG=200;NLOW=120;REVCHNGYR=10;TTMROE=15;TTMROIC=12;\
             PRICE2BK=5;QTOTD2EQ=0.8;QCURRATIO=1.5;TTMNPMGN=20;\
             TTMGROSMGN=40;TTMFCFSHR=2.5",
            Fundamentals::new(),
        );

        assert_eq!(fundamentals.pe_ratio(), Some(Decimal::new(255, 1)),);
        assert_eq!(fundamentals.eps(), Some(Decimal::new(32, 1)));
        assert_eq!(fundamentals.market_cap(), Some(Decimal::new(12345, 0)));
        assert_eq!(fundamentals.dividend_yield(), Some(Decimal::new(15, 1)));
        assert_eq!(fundamentals.beta(), Some(Decimal::new(11, 1)));
        assert_eq!(
            fundamentals.fifty_two_week_high(),
            Some(Decimal::new(200, 0)),
        );
        assert_eq!(
            fundamentals.fifty_two_week_low(),
            Some(Decimal::new(120, 0)),
        );
    }

    #[test]
    fn parse_fundamental_ratios_with_missing_values() {
        let fundamentals = InteractiveBrokersBrokerClient::parse_fundamental_ratios(
            "APENORM=-1;TTMEPSXCLX=;MKTCAP=12345",
            Fundamentals::new(),
        );

        assert_eq!(fundamentals.pe_ratio(), Some(Decimal::new(-1, 0)));
        assert!(fundamentals.eps().is_none());
        assert_eq!(fundamentals.market_cap(), Some(Decimal::new(12345, 0)));
    }

    #[test]
    fn parse_fundamental_ratios_from_empty_string() {
        let fundamentals =
            InteractiveBrokersBrokerClient::parse_fundamental_ratios("", Fundamentals::new());

        assert!(fundamentals.pe_ratio().is_none());
    }

    #[test]
    fn parse_fundamental_ratios_preserves_existing() {
        let fundamentals = Fundamentals::new().with_fifty_two_week_high(Some(Decimal::new(300, 0)));

        let fundamentals =
            InteractiveBrokersBrokerClient::parse_fundamental_ratios("APENORM=10", fundamentals);

        assert_eq!(fundamentals.pe_ratio(), Some(Decimal::new(10, 0)));
        assert_eq!(
            fundamentals.fifty_two_week_high(),
            Some(Decimal::new(300, 0)),
        );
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
            assert!(data[0].close() > Decimal::ZERO);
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
                assert!(datum.close() > Decimal::ZERO);
            }
        }

        #[tokio::test]
        async fn fetch_market_data_with_52_week_range() {
            let client = create_client(104).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);

            let fundamentals = data[0].fundamentals().unwrap();

            assert!(fundamentals.fifty_two_week_high().is_some());
            assert!(fundamentals.fifty_two_week_low().is_some());
            assert!(
                fundamentals.fifty_two_week_high().unwrap()
                    >= fundamentals.fifty_two_week_low().unwrap()
            );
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
        async fn fetch_market_data_with_dividend_yield() {
            let client = create_client(106).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);

            let fundamentals = data[0].fundamentals().unwrap();

            assert!(fundamentals.dividend_yield().is_some());
            assert!(fundamentals.dividend_yield().unwrap() > Decimal::ZERO);
        }

        #[tokio::test]
        async fn fetch_market_data_with_fundamental_ratios() {
            let client = create_client(107).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);

            let fundamentals = data[0].fundamentals().unwrap();

            assert!(fundamentals.pe_ratio().is_some());
            assert!(fundamentals.eps().is_some());
            assert!(fundamentals.market_cap().is_some());
            assert!(fundamentals.beta().is_some());
            assert!(fundamentals.revenue_growth().is_some());
            assert!(fundamentals.roe().is_some());
            assert!(fundamentals.roic().is_some());
            assert!(fundamentals.price_to_book().is_some());
            assert!(fundamentals.debt_to_equity().is_some());
            assert!(fundamentals.current_ratio().is_some());
            assert!(fundamentals.net_profit_margin().is_some());
            assert!(fundamentals.gross_margin().is_some());
            assert!(fundamentals.free_cash_flow_per_share().is_some());
        }

        #[tokio::test]
        async fn fetch_market_data_with_positive_fundamental_ratios() {
            let client = create_client(108).await;
            let data = client.market_data(&["AAPL".into()]).await.unwrap();

            assert_eq!(data.len(), 1);

            let fundamentals = data[0].fundamentals().unwrap();

            assert!(fundamentals.pe_ratio().unwrap() > Decimal::ZERO);
            assert!(fundamentals.eps().unwrap() > Decimal::ZERO);
            assert!(fundamentals.market_cap().unwrap() > Decimal::ZERO);
            assert!(fundamentals.beta().unwrap() > Decimal::ZERO);
        }
    }
}
