//! A broker client for the Interactive Brokers TWS API.

use super::{BrokerClient, BrokerClientError};
use crate::{
    ContractValue, Currency, CurrencyError, OrderFulfillment, OrderSide, OrderType, Portfolio,
    Position, Tick, TickValue,
};
use alloc::collections::BTreeMap;
use async_trait::async_trait;
use chrono::Utc;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    pin::Pin,
};
use futures::{Stream, StreamExt, stream};
use ibapi::{
    Client,
    accounts::{AccountSummaryResult, PositionUpdate, types::AccountGroup},
    contracts::{Contract, SecurityType},
    market_data::realtime::{TickType, TickTypes},
    orders::{
        Action, Order, PlaceOrder,
        order_builder::{limit_order, market_order},
    },
    prelude::Exchange,
};
use rust_decimal::Decimal;
use std::collections::HashMap;
use tracing::{debug, info, warn};

const CASH_VALUE_TAG: &str = "TotalCashValue";
const HISTORICAL_VOLATILITY_TICK: &str = "104";
const IMPLIED_VOLATILITY_TICK: &str = "106";
const MISC_STATS_TICK: &str = "165";
const IB_DIVIDENDS_TICK: &str = "456";
const SHORT_TERM_VOLUME_TICK: &str = "595";
const DELAYED_DATA_NOTICE_CODES: [i32; 2] = [10089, 10167];

macro_rules! handle_notice {
    ($notice:expr, $context:literal) => {{
        let notice = $notice;

        if notice.is_error() {
            return Err(BrokerClientError::new(format!(
                concat!($context, " error {}: {}"),
                notice.code, notice.message,
            )));
        } else if notice.is_cancellation()
            || notice.is_system_message()
            || notice.is_warning()
            || DELAYED_DATA_NOTICE_CODES.contains(&notice.code)
        {
            warn!(
                code = notice.code,
                message = notice.message.as_str(),
                concat!($context, " warning"),
            );
        } else {
            info!(
                code = notice.code,
                message = notice.message.as_str(),
                concat!($context, " notice"),
            );
        }
    }};
}

/// A broker client for the Interactive Brokers TWS API.
pub struct InteractiveBrokersBrokerClient {
    client: Client,
    account_id: String,
}

impl InteractiveBrokersBrokerClient {
    /// Creates a broker client.
    pub async fn new(
        address: &str,
        client_id: i32,
        account_id: &str,
    ) -> Result<Self, BrokerClientError> {
        let client = Client::connect(address, client_id).await?;

        client.next_valid_order_id().await?;

        Ok(Self {
            client,
            account_id: account_id.into(),
        })
    }

    async fn fetch_cash_balance(&self) -> Result<BTreeMap<Currency, Decimal>, BrokerClientError> {
        let mut subscription = self
            .client
            .account_summary(&AccountGroup::from("All"), &[CASH_VALUE_TAG])
            .await?;
        let mut cash = BTreeMap::new();

        while let Some(result) = subscription.next().await.transpose()? {
            match result {
                AccountSummaryResult::Summary(summary)
                    if summary.tag.as_str() == CASH_VALUE_TAG
                        && summary.account == self.account_id =>
                {
                    *cash.entry(summary.currency.parse()?).or_default() +=
                        summary.value.parse::<Decimal>()?
                }
                AccountSummaryResult::Summary(_) => {}
                AccountSummaryResult::End => break,
            }
        }

        Ok(cash)
    }

    async fn fetch_positions(
        &self,
        contracts: &[crate::Contract],
    ) -> Result<Vec<Position>, BrokerClientError> {
        let contract_ids = contracts
            .iter()
            .map(|contract| {
                (
                    (contract.symbol(), contract.currency(), contract.exchange()),
                    contract.id(),
                )
            })
            .collect::<HashMap<_, _>>();

        let mut subscription = self.client.positions().await?;
        let mut positions = vec![];

        while let Some(update) = subscription.next().await.transpose()? {
            match update {
                PositionUpdate::PositionEnd => break,
                PositionUpdate::Position(position) if position.account == self.account_id => {
                    let quantity = position.position.try_into()?;
                    let contract = &position.contract;

                    if contract.security_type != SecurityType::Stock {
                        warn!(
                            symbol = contract.symbol.as_str(),
                            security_type = ?contract.security_type,
                            "skipping unsupported security type",
                        );
                        continue;
                    }

                    if let Some(&contract_id) = contract_ids.get(&(
                        contract.symbol.as_str(),
                        (&contract.currency).try_into()?,
                        contract.exchange.as_str(),
                    )) {
                        positions.push(Position::new(
                            contract_id,
                            quantity,
                            position.average_cost.try_into()?,
                        ));
                    } else {
                        warn!(
                            symbol = contract.symbol.as_str(),
                            security_type = contract.security_type.to_string(),
                            exchange = contract.exchange.as_str(),
                            "skipping position for unknown contract",
                        );
                    }
                }
                PositionUpdate::Position(_) => {}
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
            TickTypes::Notice(notice) => handle_notice!(notice, "market data"),
            TickTypes::Generic(tick) => {
                ticks.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    TickValue::Price(tick.value.try_into()?),
                    now,
                ));
            }
            TickTypes::Price(_)
            | TickTypes::PriceSize(_)
            | TickTypes::String(_)
            | TickTypes::EFP(_)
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

impl Display for TickTypeError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Delayed(tick_type) => write!(formatter, "delayed tick type: {tick_type:?}"),
            Self::Unsupported(tick_type) => {
                write!(formatter, "unsupported tick type: {tick_type:?}")
            }
        }
    }
}

impl Error for TickTypeError {}

impl TryFrom<&ibapi::contracts::Currency> for Currency {
    type Error = CurrencyError;

    fn try_from(currency: &ibapi::contracts::Currency) -> Result<Self, Self::Error> {
        currency.to_string().parse()
    }
}

impl From<TickTypeError> for BrokerClientError {
    fn from(error: TickTypeError) -> Self {
        Self::new(error)
    }
}

impl From<&crate::Contract> for Contract {
    fn from(contract: &crate::Contract) -> Self {
        Self::stock(contract.symbol())
            .in_currency(contract.currency().to_string())
            .on_exchange(contract.exchange())
            .build()
    }
}

impl TryFrom<TickType> for crate::TickType {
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
            TickType::OptionHistoricalVol => Ok(Self::HistoricalVolatility),
            TickType::OptionImpliedVol => Ok(Self::ImpliedVolatility),
            TickType::ShortTermVolume3Min => Ok(Self::ThreeMinuteVolume),
            TickType::ShortTermVolume5Min => Ok(Self::FiveMinuteVolume),
            TickType::ShortTermVolume10Min => Ok(Self::TenMinuteVolume),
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
    async fn get_contract(
        &self,
        symbol: &str,
        currency: Currency,
    ) -> Result<ContractValue, BrokerClientError> {
        debug!(symbol, %currency, "resolving contract");

        let contracts = self
            .client
            .contract_details(
                &Contract::stock(symbol)
                    .in_currency(currency.to_string())
                    .build(),
            )
            .await?;

        if contracts.is_empty() {
            return Err(BrokerClientError::new(format!(
                "no contract found for symbol: {symbol}"
            )));
        }

        let contract = &contracts
            .iter()
            .find(|contract| contract.contract.exchange == Exchange::default())
            .unwrap_or(&contracts[0])
            .contract;

        Ok(ContractValue::new(
            contract.symbol.to_string(),
            (&contract.currency).try_into()?,
            contract.exchange.to_string(),
        ))
    }

    async fn portfolio(
        &self,
        contracts: &[crate::Contract],
    ) -> Result<Portfolio, BrokerClientError> {
        debug!("fetching portfolio");

        Ok(Portfolio::new(
            self.fetch_cash_balance().await?,
            self.fetch_positions(contracts).await?,
        ))
    }

    async fn subscribe_market_data(
        &self,
        contract: &crate::Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<Tick, BrokerClientError>> + Send>>,
        BrokerClientError,
    > {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            "subscribing to market data"
        );

        Ok(Box::pin(
            stream::unfold(
                self.client
                    .market_data(&contract.into())
                    .generic_ticks(&[
                        MISC_STATS_TICK,
                        HISTORICAL_VOLATILITY_TICK,
                        IMPLIED_VOLATILITY_TICK,
                        SHORT_TERM_VOLUME_TICK,
                        IB_DIVIDENDS_TICK,
                    ])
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

    async fn submit_order(
        &self,
        order: &crate::Order,
        contract: &crate::Contract,
    ) -> Result<OrderFulfillment, BrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "submitting order");

        let quantity = order
            .quantity()
            .try_into()
            .map_err(|error| BrokerClientError::new(format!("invalid quantity: {error}")))?;

        let order_id = self.client.next_order_id();
        let mut subscription = self
            .client
            .place_order(
                order_id,
                &contract.into(),
                &Order {
                    account: self.account_id.clone(),
                    ..match order.r#type() {
                        OrderType::Limit { price } => limit_order(
                            order.side().into(),
                            quantity,
                            price.try_into().map_err(|error| {
                                BrokerClientError::new(format!("invalid limit price: {error}"))
                            })?,
                        ),
                        OrderType::Market => market_order(order.side().into(), quantity),
                    }
                },
            )
            .await?;

        // TODO Wait for the order's fulfillment or cancellation.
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
                PlaceOrder::Message(notice) => handle_notice!(notice, "order"),
                PlaceOrder::CommissionReport(_)
                | PlaceOrder::ExecutionData(_)
                | PlaceOrder::OpenOrder(_) => {}
            }
        }

        Err(BrokerClientError::new(
            "order completed without a fill price",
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
        Self::new(error)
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
        assert_eq!(TickType::Open.try_into(), Ok(crate::TickType::Open),);
    }

    #[test]
    fn convert_size_tick() {
        assert_eq!(TickType::Volume.try_into(), Ok(crate::TickType::Volume),);
        assert_eq!(
            TickType::AvgVolume.try_into(),
            Ok(crate::TickType::AverageVolume),
        );
        assert_eq!(TickType::LastSize.try_into(), Ok(crate::TickType::Last),);
        assert_eq!(
            TickType::ShortTermVolume3Min.try_into(),
            Ok(crate::TickType::ThreeMinuteVolume),
        );
        assert_eq!(
            TickType::ShortTermVolume5Min.try_into(),
            Ok(crate::TickType::FiveMinuteVolume),
        );
        assert_eq!(
            TickType::ShortTermVolume10Min.try_into(),
            Ok(crate::TickType::TenMinuteVolume),
        );
    }

    #[test]
    fn convert_generic_tick() {
        assert_eq!(
            TickType::OptionHistoricalVol.try_into(),
            Ok(crate::TickType::HistoricalVolatility),
        );
        assert_eq!(
            TickType::OptionImpliedVol.try_into(),
            Ok(crate::TickType::ImpliedVolatility),
        );
    }

    #[test]
    fn reject_delayed_tick() {
        assert!(crate::TickType::try_from(TickType::DelayedOpen).is_err());
    }

    #[test]
    fn reject_unknown_tick() {
        assert!(crate::TickType::try_from(TickType::Halted).is_err());
    }

    #[cfg(feature = "interactive-brokers-test")]
    mod integration {
        use super::*;
        use crate::ContractId;
        use core::time::Duration;
        use futures::StreamExt;
        use tokio::time::timeout;

        const GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
        const ACCOUNT_ID: &str = "DU0000000";

        async fn create_client(client_id: i32) -> InteractiveBrokersBrokerClient {
            InteractiveBrokersBrokerClient::new(GATEWAY_ADDRESS, client_id, ACCOUNT_ID)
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
            let portfolio = client.portfolio(&[]).await.unwrap();

            assert!(
                portfolio
                    .cash()
                    .values()
                    .all(|&value| value >= Decimal::ZERO)
            );
        }

        #[tokio::test]
        async fn subscribe_market_data_stream() {
            let client = create_client(102).await;
            let mut stream = client
                .subscribe_market_data(&crate::Contract::restore(
                    ContractId::new(0),
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let tick = timeout(Duration::from_secs(30), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();

            assert!(tick.value().decimal() > Decimal::ZERO);
        }

        #[tokio::test]
        async fn resolve_contract() {
            let client = create_client(103).await;
            let contract = client.get_contract("AAPL", Currency::Usd).await.unwrap();

            assert_eq!(contract.symbol(), "AAPL");
            assert_eq!(contract.currency(), Currency::Usd);
        }
    }
}
