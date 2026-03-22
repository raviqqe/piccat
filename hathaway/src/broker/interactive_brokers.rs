//! A client for the Interactive Brokers TWS API.

// spell-checker: ignore forex nhig nlow
// spell-checker: ignore apenorm mktcap ttmepsxclx ttmroe ttmroic revchngyr
// spell-checker: ignore qtotd qcurratio ttmnpmgn ttmgrosmgn ttmfcfshr

use super::BrokerError;
use crate::{
    Fundamentals, MarketData, Order, OrderFulfillment, OrderSide, OrderType, Portfolio, Position,
    broker::BrokerClient,
};
use async_trait::async_trait;
use chrono::Utc;
use futures::future::join_all;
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
const FUNDAMENTAL_RATIOS_TICK: &str = "47";
const MISC_STATS_TICK: &str = "165";

/// A broker client for the Interactive Brokers TWS API.
pub struct InteractiveBrokersBrokerClient {
    client: Client,
}

impl InteractiveBrokersBrokerClient {
    /// Creates a broker client.
    pub async fn new(address: &str, client_id: i32) -> Result<Self, BrokerError> {
        Ok(Self {
            client: Client::connect(address, client_id).await?,
        })
    }

    // TODO Consider specifying the cash account ID directly.
    async fn fetch_cash_balance(&self) -> Result<Decimal, BrokerError> {
        let mut subscription = self
            .client
            .account_summary(&AccountGroup::from("All"), &[CASH_VALUE_TAG])
            .await?;
        let mut cash = Decimal::ZERO;

        while let Some(result) = subscription.next().await.transpose()? {
            if let AccountSummaryResult::Summary(summary) = result
                && summary.tag.as_str() == CASH_VALUE_TAG
            {
                cash += summary.value.parse::<Decimal>()?;
            }
        }

        Ok(cash)
    }

    async fn fetch_positions(&self) -> Result<Vec<Position>, BrokerError> {
        let mut subscription = self.client.positions().await?;
        let mut positions = vec![];

        while let Some(result) = subscription.next().await {
            let PositionUpdate::Position(position) = result? else {
                continue;
            };
            let quantity = Decimal::try_from(position.position)?;

            if quantity.is_zero() || position.contract.security_type != SecurityType::Stock {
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

        Ok(positions)
    }

    // TODO Fetch order books.
    async fn fetch_snapshot(&self, symbol: &str) -> Result<MarketData, BrokerError> {
        let mut subscription = self
            .client
            .market_data(&Contract::stock(symbol).build())
            .snapshot()
            .generic_ticks(&[FUNDAMENTAL_RATIOS_TICK, MISC_STATS_TICK])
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

        while let Some(result) = subscription.next().await {
            match result? {
                TickTypes::Price(tick) => {
                    let price = Decimal::try_from(tick.price)?;

                    match tick.tick_type {
                        TickType::Open => open = price,
                        TickType::High => high = price,
                        TickType::Low => low = price,
                        TickType::Close | TickType::Last => close = price,
                        TickType::Bid => bid = Some(price),
                        TickType::Ask => ask = Some(price),
                        _ => {}
                    }
                }
                TickTypes::Size(tick) => match tick.tick_type {
                    TickType::Volume => volume = tick.size as u64,
                    TickType::BidSize => bid_size = Some(tick.size as u64),
                    TickType::AskSize => ask_size = Some(tick.size as u64),
                    TickType::AvgVolume => average_volume = Some(tick.size as u64),
                    _ => {}
                },
                TickTypes::PriceSize(tick) => {
                    let price = Decimal::try_from(tick.price)?;

                    match tick.price_tick_type {
                        TickType::Open => open = price,
                        TickType::High => high = price,
                        TickType::Low => low = price,
                        TickType::Close | TickType::Last => close = price,
                        TickType::Bid => bid = Some(price),
                        TickType::Ask => ask = Some(price),
                        _ => {}
                    }

                    match tick.size_tick_type {
                        TickType::BidSize => bid_size = Some(tick.size as u64),
                        TickType::AskSize => ask_size = Some(tick.size as u64),
                        _ => {}
                    }
                }
                TickTypes::String(tick) => {
                    if tick.tick_type == TickType::FundamentalRatios {
                        fundamentals = Self::parse_fundamental_ratios(&tick.value);
                    }
                }
                TickTypes::SnapshotEnd => break,
                TickTypes::EFP(_)
                | TickTypes::Generic(_)
                | TickTypes::Notice(_)
                | TickTypes::OptionComputation(_)
                | TickTypes::RequestParameters(_) => {}
            }
        }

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

    fn parse_fundamental_ratios(ratios: &str) -> Fundamentals {
        let mut fundamentals = Fundamentals::default();

        for pair in ratios.split(';') {
            let Some((key, value)) = pair.split_once('=') else {
                continue;
            };
            let setter = match key {
                "APENORM" => Fundamentals::with_pe_ratio,
                "TTMEPSXCLX" => Fundamentals::with_eps,
                "MKTCAP" => Fundamentals::with_market_cap,
                "YIELD" => Fundamentals::with_dividend_yield,
                "BETA" => Fundamentals::with_beta,
                "NHIG" => Fundamentals::with_fifty_two_week_high,
                "NLOW" => Fundamentals::with_fifty_two_week_low,
                "REVCHNGYR" => Fundamentals::with_revenue_growth,
                "TTMROE" => Fundamentals::with_roe,
                "TTMROIC" => Fundamentals::with_roic,
                "PRICE2BK" => Fundamentals::with_price_to_book,
                "QTOTD2EQ" => Fundamentals::with_debt_to_equity,
                "QCURRATIO" => Fundamentals::with_current_ratio,
                "TTMNPMGN" => Fundamentals::with_net_profit_margin,
                "TTMGROSMGN" => Fundamentals::with_gross_margin,
                "TTMFCFSHR" => Fundamentals::with_free_cash_flow_per_share,
                _ => continue,
            };
            let Ok(decimal) = value.parse::<Decimal>() else {
                continue;
            };

            fundamentals = setter(fundamentals, Some(decimal));
        }

        fundamentals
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
        Ok(join_all(symbols.iter().map(|symbol| async move {
            debug!(symbol, "fetching market data");

            match self.fetch_snapshot(symbol).await {
                Ok(data) => Some(data),
                Err(error) => {
                    warn!(symbol, %error, "skipping market data");
                    None
                }
            }
        }))
        .await
        .into_iter()
        .flatten()
        .collect())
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

        let mut price = None;

        while let Some(update) = subscription.next().await {
            match update? {
                PlaceOrder::OrderStatus(status) => {
                    debug!(
                        order_id,
                        status = status.status.as_str(),
                        filled = status.filled,
                        "order status",
                    );

                    // TODO Check the status explicitly.
                    if status.filled > 0.0 {
                        price = Some(Decimal::try_from(status.average_fill_price)?);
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

        Ok(OrderFulfillment::new(price.ok_or_else(|| {
            BrokerError::Other("order completed without a fill price".into())
        })?))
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
    fn parse_empty_ratios() {
        let fundamentals = InteractiveBrokersBrokerClient::parse_fundamental_ratios("");

        assert!(fundamentals.pe_ratio().is_none());
    }

    #[test]
    fn parse_pe_and_eps() {
        let fundamentals = InteractiveBrokersBrokerClient::parse_fundamental_ratios(
            "APENORM=28.50;TTMEPSXCLX=6.30",
        );

        assert_eq!(fundamentals.pe_ratio(), Some(Decimal::new(2850, 2)));
        assert_eq!(fundamentals.eps(), Some(Decimal::new(630, 2)));
    }

    #[test]
    fn parse_all_ratios() {
        let fundamentals = InteractiveBrokersBrokerClient::parse_fundamental_ratios(
            "APENORM=28.50;TTMEPSXCLX=6.30;MKTCAP=3000000;YIELD=0.55;BETA=1.20;NHIG=199.62;NLOW=164.08;\
             REVCHNGYR=12.50;TTMROE=35.20;TTMROIC=28.10;PRICE2BK=45.30;QTOTD2EQ=1.80;\
             QCURRATIO=1.05;TTMNPMGN=25.40;TTMGROSMGN=43.60;TTMFCFSHR=6.50",
        );

        assert_eq!(fundamentals.pe_ratio(), Some(Decimal::new(2850, 2)));
        assert_eq!(fundamentals.eps(), Some(Decimal::new(630, 2)));
        assert_eq!(fundamentals.market_cap(), Some(Decimal::new(3000000, 0)));
        assert_eq!(fundamentals.dividend_yield(), Some(Decimal::new(55, 2)));
        assert_eq!(fundamentals.beta(), Some(Decimal::new(120, 2)));
        assert_eq!(
            fundamentals.fifty_two_week_high(),
            Some(Decimal::new(19962, 2))
        );
        assert_eq!(
            fundamentals.fifty_two_week_low(),
            Some(Decimal::new(16408, 2))
        );
        assert_eq!(fundamentals.revenue_growth(), Some(Decimal::new(1250, 2)));
        assert_eq!(fundamentals.roe(), Some(Decimal::new(3520, 2)));
        assert_eq!(fundamentals.roic(), Some(Decimal::new(2810, 2)));
        assert_eq!(fundamentals.price_to_book(), Some(Decimal::new(4530, 2)));
        assert_eq!(fundamentals.debt_to_equity(), Some(Decimal::new(180, 2)));
        assert_eq!(fundamentals.current_ratio(), Some(Decimal::new(105, 2)));
        assert_eq!(
            fundamentals.net_profit_margin(),
            Some(Decimal::new(2540, 2))
        );
        assert_eq!(fundamentals.gross_margin(), Some(Decimal::new(4360, 2)));
        assert_eq!(
            fundamentals.free_cash_flow_per_share(),
            Some(Decimal::new(650, 2))
        );
    }

    #[test]
    fn skip_invalid_ratios() {
        let fundamentals = InteractiveBrokersBrokerClient::parse_fundamental_ratios(
            "APENORM=28.50;INVALID;=bad;KEY=some-string",
        );

        assert_eq!(fundamentals.pe_ratio(), Some(Decimal::new(2850, 2)));
    }
}
