//! A broker client for the Interactive Brokers TWS API.

mod market_depth;
mod news;
mod notice;
mod order_result;

use self::{
    market_depth::market_depth_stream,
    news::{broad_tape_news_stream, contract_news_stream},
    notice::process_notice,
    order_result::convert_order_updates,
};
use super::{BrokerClient, BrokerClientError, ExternalOrder};
use crate::{
    BrokerKind, Cache, ContractValue, Currency, CurrencyError, OrderAnalysis, OrderSide, OrderType,
    OrderValue, Position, Tick, TickSet, TimeInForce,
    broker_client::{MarketDepthStream, NewsArticleStream, OrderResultStream},
};
use alloc::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use async_trait::async_trait;
use chrono::Utc;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
    pin::Pin,
    time::Duration,
};
use futures::{Stream, StreamExt, stream};
use ibapi::{
    Client, ConnectionOptions,
    accounts::{AccountSummaryResult, PositionUpdate, types::AccountGroup},
    contracts::{Contract, SecurityType},
    market_data::{
        MarketDataType,
        realtime::{TickType, TickTypes},
    },
    orders::{
        Action, Order, PlaceOrder, TimeInForce as IbTimeInForce,
        order_builder::{limit_order, market_order},
    },
    subscriptions::Subscription,
};
use rust_decimal::Decimal;
use serde_json::json;
use std::sync::LazyLock;
use tracing::{debug, info, warn};

static LEDGER_TAGS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    Currency::ALL
        .iter()
        .map(|currency| -> &'static str { format!("$LEDGER:{currency}").leak() })
        .collect()
});

const CASH_BALANCE_TAG: &str = "CashBalance";
const HISTORICAL_VOLATILITY_TICK: &str = "104";
const IMPLIED_VOLATILITY_TICK: &str = "106";
const MISC_STATS_TICK: &str = "165";
const REALTIME_VOLUME_TICK: &str = "233";
const IB_DIVIDENDS_TICK: &str = "456";
const SHORT_TERM_VOLUME_TICK: &str = "595";
const GENERIC_TICKS: [&str; 6] = [
    HISTORICAL_VOLATILITY_TICK,
    IMPLIED_VOLATILITY_TICK,
    MISC_STATS_TICK,
    REALTIME_VOLUME_TICK,
    IB_DIVIDENDS_TICK,
    SHORT_TERM_VOLUME_TICK,
];
const REALTIME_VOLUME_VWAP_INDEX: usize = 4;
const SMART_DEPTH: bool = true;
const FILLED_ORDER_STATUS: &str = "Filled";
const SUBMITTED_ORDER_STATUSES: &[&str] =
    &[FILLED_ORDER_STATUS, "Inactive", "PreSubmitted", "Submitted"];
// Note that the "Inactive" state is NOT a terminal state.
// See https://www.interactivebrokers.com/campus/ibkr-api-page/twsapi-doc/#order-status.
const TERMINAL_ORDER_STATUSES: &[&str] = &[FILLED_ORDER_STATUS, "ApiCancelled", "Cancelled"];
const ORDER_UPDATE_STATE_TTL: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// A broker client for the Interactive Brokers TWS API.
pub struct InteractiveBrokersBrokerClient {
    client: Arc<Client>,
    account_id: String,
    cache: Arc<dyn Cache + Send + Sync>,
    news_providers: BTreeSet<String>,
}

impl InteractiveBrokersBrokerClient {
    /// Creates a broker client.
    pub async fn try_new(
        address: &str,
        client_id: i32,
        account_id: &str,
        nagle: bool,
        cache: Arc<dyn Cache + Send + Sync>,
        news_providers: BTreeSet<String>,
    ) -> Result<Self, BrokerClientError> {
        let client = Client::connect_with_options(
            address,
            client_id,
            ConnectionOptions::default().tcp_no_delay(!nagle),
        )
        .await?;

        client.next_valid_order_id().await?;

        if is_paper_account(account_id) {
            client
                .switch_market_data_type(MarketDataType::Delayed)
                .await?;
        }

        Ok(Self {
            client: Arc::new(client),
            account_id: account_id.into(),
            cache,
            news_providers,
        })
    }

    fn build_order(
        &self,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
        time_in_force: TimeInForce,
        what_if: bool,
    ) -> Result<Order, BrokerClientError> {
        let quantity = quantity
            .try_into()
            .map_err(|error| BrokerClientError::new(format!("invalid quantity: {error}")))?;

        Ok(Order {
            account: self.account_id.clone(),
            tif: time_in_force.into(),
            what_if,
            ..match r#type {
                OrderType::Limit { price } => limit_order(
                    side.into(),
                    quantity,
                    price.try_into().map_err(|error| {
                        BrokerClientError::new(format!("invalid limit price: {error}"))
                    })?,
                ),
                OrderType::Market => market_order(side.into(), quantity),
            }
        })
    }

    fn tick_stream(
        subscription: Subscription<TickTypes>,
    ) -> impl Stream<Item = Result<TickSet, BrokerClientError>> + Send {
        stream::unfold(subscription, |mut subscription| async move {
            match subscription.next().await? {
                Ok(TickTypes::SnapshotEnd) => None,
                Ok(types) => Some((Self::convert_ticks(types), subscription)),
                Err(error) => Some((Err(error.into()), subscription)),
            }
        })
    }

    fn convert_ticks(types: TickTypes) -> Result<TickSet, BrokerClientError> {
        macro_rules! try_tick_type {
            ($type:expr) => {
                match $type.try_into() {
                    Ok(tick_type) => tick_type,
                    Err(TickTypeError::Unsupported(tick_type)) => {
                        debug!(?tick_type, "skipping unsupported tick type");
                        return Ok(Default::default());
                    }
                }
            };
        }

        let now = Utc::now();
        let mut prices = vec![];
        let mut sizes = vec![];

        match types {
            // TODO Allow negative prices.
            TickTypes::Price(tick) if tick.price > 0.0 => {
                prices.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    Decimal::try_from(tick.price)?,
                    now,
                ));
            }
            TickTypes::Size(tick) => {
                sizes.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    u64::try_from(Decimal::try_from(tick.size)?)?,
                    now,
                ));
            }
            // TODO Allow negative prices.
            TickTypes::PriceSize(tick) if tick.price > 0.0 => {
                prices.push(Tick::new(
                    try_tick_type!(tick.price_tick_type),
                    Decimal::try_from(tick.price)?,
                    now,
                ));

                sizes.push(Tick::new(
                    try_tick_type!(tick.size_tick_type),
                    u64::try_from(Decimal::try_from(tick.size)?)?,
                    now,
                ));
            }
            TickTypes::Notice(notice) => process_notice(&notice, "market data")?,
            TickTypes::Generic(tick) => {
                prices.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    Decimal::try_from(tick.value)?,
                    now,
                ));
            }
            TickTypes::String(tick) if tick.tick_type == TickType::RtVolume => {
                if let Some(vwap) = parse_realtime_volume_vwap(&tick.value)? {
                    prices.push(Tick::new(crate::TickType::Vwap, vwap, now));
                }
            }
            TickTypes::Price(_)
            | TickTypes::PriceSize(_)
            | TickTypes::String(_)
            | TickTypes::EFP(_)
            | TickTypes::OptionComputation(_)
            | TickTypes::SnapshotEnd
            | TickTypes::RequestParameters(_) => {}
        }

        Ok(TickSet::new(prices, sizes))
    }
}

fn parse_realtime_volume_vwap(value: &str) -> Result<Option<Decimal>, BrokerClientError> {
    let Some(field) = value.split(';').nth(REALTIME_VOLUME_VWAP_INDEX) else {
        return Ok(None);
    };

    Ok(if field.is_empty() {
        None
    } else {
        Some(field.parse()?)
    })
}

#[derive(Debug, PartialEq)]
pub enum TickTypeError {
    Unsupported(TickType),
}

impl Display for TickTypeError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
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

impl TryFrom<TickType> for crate::TickType {
    type Error = TickTypeError;

    fn try_from(tick_type: TickType) -> Result<Self, Self::Error> {
        match tick_type {
            TickType::Open | TickType::DelayedOpen => Ok(Self::Open),
            TickType::High | TickType::DelayedHigh => Ok(Self::High),
            TickType::Low | TickType::DelayedLow => Ok(Self::Low),
            TickType::Close | TickType::DelayedClose => Ok(Self::Close),
            TickType::Last
            | TickType::LastSize
            | TickType::DelayedLast
            | TickType::DelayedLastSize => Ok(Self::Last),
            TickType::Bid | TickType::BidSize | TickType::DelayedBid | TickType::DelayedBidSize => {
                Ok(Self::Bid)
            }
            TickType::Ask | TickType::AskSize | TickType::DelayedAsk | TickType::DelayedAskSize => {
                Ok(Self::Ask)
            }
            TickType::High13Week => Ok(Self::ThirteenWeekHigh),
            TickType::Low13Week => Ok(Self::ThirteenWeekLow),
            TickType::High26Week => Ok(Self::TwentySixWeekHigh),
            TickType::Low26Week => Ok(Self::TwentySixWeekLow),
            TickType::High52Week => Ok(Self::FiftyTwoWeekHigh),
            TickType::Low52Week => Ok(Self::FiftyTwoWeekLow),
            TickType::Volume | TickType::DelayedVolume => Ok(Self::Volume),
            TickType::AvgVolume => Ok(Self::AverageVolume),
            TickType::OptionHistoricalVol => Ok(Self::HistoricalVolatility),
            TickType::OptionImpliedVol => Ok(Self::ImpliedVolatility),
            TickType::ShortTermVolume3Min => Ok(Self::ThreeMinuteVolume),
            TickType::ShortTermVolume5Min => Ok(Self::FiveMinuteVolume),
            TickType::ShortTermVolume10Min => Ok(Self::TenMinuteVolume),
            _ => Err(TickTypeError::Unsupported(tick_type)),
        }
    }
}

#[async_trait]
impl BrokerClient for InteractiveBrokersBrokerClient {
    fn paper(&self) -> bool {
        is_paper_account(&self.account_id)
    }

    async fn contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, BrokerClientError> {
        debug!(symbol, %currency, exchange, "listing contracts");

        let mut builder = Contract::stock(symbol).in_currency(currency.to_string());

        if let Some(exchange) = exchange {
            builder = builder.on_exchange(exchange);
        }

        self.client
            .contract_details(&builder.build())
            .await?
            .iter()
            .map(|details| {
                Ok(ContractValue::new(
                    details.contract.symbol.to_string(),
                    (&details.contract.currency).try_into()?,
                    details.contract.exchange.to_string(),
                ))
            })
            .collect()
    }

    async fn cash(&self) -> Result<BTreeMap<Currency, Decimal>, BrokerClientError> {
        debug!("fetching cash balances");

        let mut subscription = self
            .client
            .account_summary(&AccountGroup::from("All"), &LEDGER_TAGS)
            .await?;
        let mut cash = BTreeMap::new();
        let mut skipped_tags = BTreeSet::default();

        while let Some(result) = subscription.next().await.transpose()? {
            match result {
                AccountSummaryResult::Summary(summary)
                    if summary.tag.as_str() == CASH_BALANCE_TAG
                        && summary.account == self.account_id =>
                {
                    info!(
                        account = summary.account,
                        currency = summary.currency,
                        tag = summary.tag,
                        "account summary entry received"
                    );
                    *cash.entry(summary.currency.parse()?).or_default() +=
                        summary.value.parse::<Decimal>()?
                }
                AccountSummaryResult::Summary(summary) => {
                    skipped_tags.insert(summary.tag);
                }
                AccountSummaryResult::End => break,
            }
        }

        if !skipped_tags.is_empty() {
            debug!(
                tags = skipped_tags.into_iter().collect::<Vec<_>>().join(","),
                "account summary entries skipped"
            );
        }

        Ok(cash)
    }

    async fn positions(&self) -> Result<BTreeMap<ContractValue, Position>, BrokerClientError> {
        debug!("fetching positions");

        let mut subscription = self.client.positions().await?;
        let mut positions = BTreeMap::new();

        while let Some(update) = subscription.next().await.transpose()? {
            match update {
                PositionUpdate::PositionEnd => break,
                PositionUpdate::Position(position) if position.account == self.account_id => {
                    let contract = &position.contract;

                    if contract.security_type != SecurityType::Stock {
                        warn!(
                            symbol = contract.symbol.as_str(),
                            security_type = ?contract.security_type,
                            "skipping unsupported security type",
                        );
                        continue;
                    }

                    positions.insert(
                        ContractValue::new(
                            contract.symbol.to_string(),
                            (&contract.currency).try_into()?,
                            contract.exchange.to_string(),
                        ),
                        Position::new(
                            position.position.try_into()?,
                            position.average_cost.try_into()?,
                        ),
                    );
                }
                PositionUpdate::Position(_) => {}
            }
        }

        Ok(positions)
    }

    async fn subscribe_market_data(
        &self,
        contract: &crate::Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<TickSet, BrokerClientError>> + Send>>,
        BrokerClientError,
    > {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            "subscribing to market data"
        );

        let contract = build_contract(contract);

        Ok(Box::pin(
            Self::tick_stream(
                self.client
                    .market_data(&contract)
                    .snapshot()
                    .subscribe()
                    .await?,
            )
            .chain(Self::tick_stream(
                self.client
                    .market_data(&contract)
                    .generic_ticks(&GENERIC_TICKS)
                    .subscribe()
                    .await?,
            )),
        ))
    }

    async fn subscribe_market_depth(
        &self,
        contract: &crate::Contract,
        levels: usize,
    ) -> Result<MarketDepthStream, BrokerClientError> {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            levels,
            "subscribing to market depth",
        );

        Ok(market_depth_stream(
            self.client
                .market_depth(&build_contract(contract), levels.try_into()?, SMART_DEPTH)
                .await?,
        ))
    }

    async fn subscribe_news(&self) -> Result<Option<NewsArticleStream>, BrokerClientError> {
        if self.news_providers.is_empty() {
            debug!("skipping news subscription");
            return Ok(None);
        }

        debug!("subscribing to news");

        Ok(Some(
            broad_tape_news_stream(self.client.clone(), &self.news_providers).await?,
        ))
    }

    async fn subscribe_contract_news(
        &self,
        contract: &crate::Contract,
    ) -> Result<NewsArticleStream, BrokerClientError> {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            "subscribing to contract news",
        );

        contract_news_stream(self.client.clone(), &build_contract(contract)).await
    }

    async fn order_results(&self) -> Result<OrderResultStream, BrokerClientError> {
        debug!("subscribing to order updates");

        Ok(Box::pin(convert_order_updates(
            self.client.order_update_stream().await?,
            self.cache.clone(),
            ORDER_UPDATE_STATE_TTL,
            self.account_id.clone(),
        )))
    }

    async fn submit_order(
        &self,
        order: &crate::Order,
        contract: &crate::Contract,
    ) -> Result<ExternalOrder, BrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "submitting order");

        let order_id = self.client.next_order_id();
        let mut subscription = self
            .client
            .place_order(
                order_id,
                &build_contract(contract),
                &self.build_order(
                    order.side(),
                    order.r#type(),
                    order.quantity(),
                    order.time_in_force(),
                    false,
                )?,
            )
            .await?;

        let mut metadata = None;
        let mut status = None;

        while let Some(order) = subscription.next().await.transpose()? {
            match order {
                PlaceOrder::OpenOrder(order) => {
                    info!(
                        order_id = order.order_id,
                        status = order.order_state.status,
                        "order submission open",
                    );

                    status = Some(order.order_state.status.clone());
                    metadata = Some(json!({
                        "perm_id": order.order.perm_id,
                        "parent_id": order.order.parent_id,
                        "client_id": order.order.client_id,
                        "status": order.order_state.status,
                    }));
                }
                PlaceOrder::OrderStatus(order) => {
                    info!(
                        filled = order.filled,
                        order_id = order.order_id,
                        perm_id = order.perm_id,
                        status = order.status,
                        "order submission status",
                    );

                    status = Some(order.status.clone());
                    metadata = Some(json!({
                        "perm_id": order.perm_id,
                        "parent_id": order.parent_id,
                        "client_id": order.client_id,
                        "status": order.status,
                    }));
                }
                PlaceOrder::Message(notice) => process_notice(&notice, "order submission")?,
                PlaceOrder::CommissionReport(_) | PlaceOrder::ExecutionData(_) => {}
            }

            // Break a loop as soon as an order ends up in a submission success or failure
            // state. The TWS API does not stop the subscription stream even after
            // cancellation on some occasions.
            if status.as_deref().is_some_and(|status| {
                SUBMITTED_ORDER_STATUSES.contains(&status) || FILLED_ORDER_STATUS.contains(status)
            }) {
                break;
            }
        }

        if status
            .as_deref()
            .map(|status| SUBMITTED_ORDER_STATUSES.contains(&status))
            .unwrap_or_default()
        {
            Ok(ExternalOrder::new(
                order_id.to_string(),
                BrokerKind::InteractiveBrokers,
                metadata.ok_or_else(|| {
                    BrokerClientError::new(format!("metadata missing for order {}", order.id()))
                })?,
            ))
        } else {
            Err(BrokerClientError::new(format!(
                "submission failed for order {}: {}",
                order.id(),
                status.unwrap_or_default()
            )))
        }
    }

    async fn cancel_order(&self, external_id: &str) -> Result<(), BrokerClientError> {
        debug!(external_id, "cancelling order");

        self.client
            .cancel_order(
                external_id.parse().map_err(|error| {
                    BrokerClientError::new(format!("invalid order id: {error}"))
                })?,
                "",
            )
            .await?;

        Ok(())
    }

    async fn analyze_order(
        &self,
        order: &OrderValue,
        contract: &crate::Contract,
    ) -> Result<OrderAnalysis, BrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "analyzing order");

        let order_id = self.client.next_order_id();
        let subscription = self
            .client
            .place_order(
                order_id,
                &build_contract(contract),
                &self.build_order(
                    order.side(),
                    order.r#type(),
                    order.quantity(),
                    order.time_in_force(),
                    true,
                )?,
            )
            .await?;

        wait_for_analysis(order_id, subscription).await
    }
}

fn build_contract(contract: &crate::Contract) -> Contract {
    // We ignore exchanges specified in orders for smart routing by IB.
    Contract::stock(contract.symbol())
        .in_currency(contract.currency().to_string())
        .build()
}

async fn wait_for_analysis(
    order_id: i32,
    mut subscription: Subscription<PlaceOrder>,
) -> Result<OrderAnalysis, BrokerClientError> {
    while let Some(order) = subscription.next().await.transpose()? {
        match order {
            PlaceOrder::OpenOrder(data) => {
                let commission = data
                    .order_state
                    .commission
                    .or(data.order_state.maximum_commission)
                    .or(data.order_state.minimum_commission)
                    .unwrap_or_default();

                info!(
                    commission,
                    commission_currency = data.order_state.commission_currency,
                    order_id,
                    reject_reason = data.order_state.reject_reason,
                    "open what-if order"
                );

                return if data.order_state.reject_reason.is_empty() {
                    Ok(OrderAnalysis::new(
                        Decimal::try_from(commission)?,
                        if data.order_state.commission_currency.is_empty() {
                            Default::default()
                        } else {
                            data.order_state.commission_currency.parse()?
                        },
                    ))
                } else {
                    Err(BrokerClientError::new(data.order_state.reject_reason))
                };
            }
            PlaceOrder::Message(notice) => {
                process_notice(&notice, &format!("what-if order {order_id}"))?
            }
            PlaceOrder::OrderStatus(_)
            | PlaceOrder::ExecutionData(_)
            | PlaceOrder::CommissionReport(_) => {}
        }
    }

    Err(BrokerClientError::new(format!(
        "what-if order {order_id} subscription closed",
    )))
}

impl From<OrderSide> for Action {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => Self::Buy,
            OrderSide::Sell => Self::Sell,
        }
    }
}

impl From<TimeInForce> for IbTimeInForce {
    fn from(time_in_force: TimeInForce) -> Self {
        match time_in_force {
            TimeInForce::Day => Self::Day,
            TimeInForce::FillOrKill => Self::FillOrKill,
            TimeInForce::ImmediateOrCancel => Self::ImmediateOrCancel,
        }
    }
}

impl From<ibapi::Error> for BrokerClientError {
    fn from(error: ibapi::Error) -> Self {
        Self::new(error)
    }
}

fn is_paper_account(account_id: &str) -> bool {
    account_id.starts_with('D')
}

#[cfg(test)]
mod tests {
    use super::*;

    mod paper {
        use super::super::is_paper_account;

        #[test]
        fn detect_paper_account() {
            assert!(is_paper_account("DU1234567"));
        }

        #[test]
        fn detect_live_account() {
            assert!(!is_paper_account("U1234567"));
        }
    }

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
    fn convert_delayed_tick() {
        assert_eq!(TickType::DelayedOpen.try_into(), Ok(crate::TickType::Open));
        assert_eq!(
            TickType::DelayedClose.try_into(),
            Ok(crate::TickType::Close),
        );
        assert_eq!(TickType::DelayedBid.try_into(), Ok(crate::TickType::Bid));
        assert_eq!(TickType::DelayedAsk.try_into(), Ok(crate::TickType::Ask));
        assert_eq!(TickType::DelayedLast.try_into(), Ok(crate::TickType::Last));
        assert_eq!(
            TickType::DelayedBidSize.try_into(),
            Ok(crate::TickType::Bid),
        );
        assert_eq!(
            TickType::DelayedAskSize.try_into(),
            Ok(crate::TickType::Ask),
        );
        assert_eq!(
            TickType::DelayedLastSize.try_into(),
            Ok(crate::TickType::Last),
        );
        assert_eq!(
            TickType::DelayedVolume.try_into(),
            Ok(crate::TickType::Volume),
        );
    }

    #[test]
    fn reject_unknown_tick() {
        assert!(crate::TickType::try_from(TickType::Halted).is_err());
    }

    mod realtime_volume {
        use super::*;
        use ibapi::market_data::realtime::TickString;

        #[test]
        fn parse_vwap() {
            assert_eq!(
                parse_realtime_volume_vwap("150.10;100;1700000000000;1000000;150.05;true").unwrap(),
                Some(Decimal::new(15005, 2)),
            );
        }

        #[test]
        fn parse_vwap_with_empty_last_fields() {
            assert_eq!(
                parse_realtime_volume_vwap(";;1700000000000;1000000;150.05;false").unwrap(),
                Some(Decimal::new(15005, 2)),
            );
        }

        #[test]
        fn skip_empty_vwap() {
            assert!(
                parse_realtime_volume_vwap(";;1700000000000;1000000;;true")
                    .unwrap()
                    .is_none(),
            );
        }

        #[test]
        fn skip_missing_vwap_field() {
            assert!(
                parse_realtime_volume_vwap("150.10;100;1700000000000;1000000")
                    .unwrap()
                    .is_none()
            );
        }

        #[test]
        fn reject_malformed_vwap() {
            assert!(parse_realtime_volume_vwap(";;0;0;not-a-number;true").is_err());
        }

        #[test]
        fn convert_to_vwap_price_tick() {
            let ticks =
                InteractiveBrokersBrokerClient::convert_ticks(TickTypes::String(TickString {
                    tick_type: TickType::RtVolume,
                    value: "150.10;100;1700000000000;1000000;150.05;true".into(),
                }))
                .unwrap();

            assert_eq!(ticks.prices().len(), 1);
            assert_eq!(ticks.prices()[0].r#type(), crate::TickType::Vwap);
            assert_eq!(ticks.prices()[0].value(), Decimal::new(15005, 2));
            assert!(ticks.sizes().is_empty());
        }

        #[test]
        fn skip_non_realtime_volume_string_ticks() {
            let ticks =
                InteractiveBrokersBrokerClient::convert_ticks(TickTypes::String(TickString {
                    tick_type: TickType::LastTimestamp,
                    value: "1700000000".into(),
                }))
                .unwrap();

            assert!(ticks.prices().is_empty());
            assert!(ticks.sizes().is_empty());
        }
    }

    #[cfg(feature = "interactive-brokers-test")]
    mod integration {
        use super::*;
        use crate::{ContractId, MemoryCache};
        use futures::StreamExt;
        use tokio::time::timeout;

        const GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
        const ACCOUNT_ID: &str = "DU0000000";

        async fn create_client(client_id: i32) -> InteractiveBrokersBrokerClient {
            InteractiveBrokersBrokerClient::try_new(
                GATEWAY_ADDRESS,
                client_id,
                ACCOUNT_ID,
                false,
                Arc::new(MemoryCache::new()),
                BTreeSet::new(),
            )
            .await
            .unwrap()
        }

        #[tokio::test]
        async fn connect() {
            create_client(100).await;
        }

        #[tokio::test]
        async fn fetch_cash() {
            let client = create_client(101).await;

            assert!(
                client
                    .cash()
                    .await
                    .unwrap()
                    .values()
                    .all(|&value| value >= Decimal::ZERO)
            );
        }

        #[tokio::test]
        async fn fetch_positions() {
            assert!(
                create_client(104)
                    .await
                    .positions()
                    .await
                    .unwrap()
                    .is_empty()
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

            let ticks = timeout(Duration::from_secs(30), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();

            assert!(!ticks.prices().is_empty() || !ticks.sizes().is_empty());
        }

        #[tokio::test]
        async fn list_contracts() {
            let client = create_client(103).await;
            let contracts = client
                .contracts("AAPL", Currency::Usd, Some("SMART"))
                .await
                .unwrap();

            assert!(!contracts.is_empty());
            assert!(contracts.iter().all(
                |contract| contract.symbol() == "AAPL" && contract.currency() == Currency::Usd
            ));
        }
    }
}
