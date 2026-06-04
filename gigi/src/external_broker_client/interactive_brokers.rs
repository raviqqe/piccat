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
use super::{ExternalBrokerClient, ExternalBrokerClientError, ExternalOrder};
use crate::{
    account_store::AccountStore,
    external_broker_client::{MarketDepthStream, NewsArticleStream, OrderResultStream},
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
    iter::once,
    pin::Pin,
    time::Duration,
};
use futures::{Stream, StreamExt, stream};
use ibapi::{
    Client,
    accounts::{AccountSummaryResult, PositionUpdate, types::AccountGroup},
    contracts::{Contract, SecurityType, tick_types::TickType},
    market_data::{SmartDepth, realtime::TickTypes},
    orders::{
        Action, Order, OrderStatusKind, PlaceOrder, TimeInForce as IbTimeInForce,
        order_builder::{limit_order, market_order},
    },
    subscriptions::{Subscription, SubscriptionItem},
};
use mafty::{
    BrokerKind, Cache, ContractValue, Currency, CurrencyError, OrderAnalysis, OrderSide, OrderType,
    OrderValue, Position, Tick, TickSet, TimeInForce,
};
use rust_decimal::Decimal;
use serde_json::json;
use std::sync::LazyLock;
use tracing::{debug, info, warn};
use uuid::Uuid;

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
const SUBMITTED_ORDER_STATUSES: &[OrderStatusKind] = &[
    OrderStatusKind::Filled,
    OrderStatusKind::Inactive,
    OrderStatusKind::PreSubmitted,
    OrderStatusKind::Submitted,
];
// Note that the "Inactive" state is NOT a terminal state.
// See https://www.interactivebrokers.com/campus/ibkr-api-page/twsapi-doc/#order-status.
const TERMINAL_ORDER_STATUSES: &[OrderStatusKind] = &[
    OrderStatusKind::Filled,
    OrderStatusKind::ApiCancelled,
    OrderStatusKind::Cancelled,
];
const ORDER_UPDATE_STATE_TTL: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// An account connection to an IB Gateway.
struct AccountConnection {
    client: Arc<Client>,
    ib_account: String,
}

/// A broker client for the Interactive Brokers TWS API.
pub struct InteractiveBrokersExternalBrokerClient {
    connections: BTreeMap<Uuid, AccountConnection>,
    live_client: Arc<Client>,
    paper_client: Option<Arc<Client>>,
    primary_account: Uuid,
    cache: Arc<dyn Cache + Send + Sync>,
    news_providers: BTreeSet<String>,
}

impl InteractiveBrokersExternalBrokerClient {
    /// Creates a broker client.
    pub async fn try_new(
        live_address: &str,
        paper_address: Option<&str>,
        client_id: i32,
        account_store: &(dyn AccountStore + Send + Sync),
        nagle: bool,
        cache: Arc<dyn Cache + Send + Sync>,
        news_providers: BTreeSet<String>,
    ) -> Result<Self, ExternalBrokerClientError> {
        let live_client = Arc::new(connect(live_address, client_id, nagle).await?);
        let paper_client = if let Some(address) = paper_address {
            Some(Arc::new(connect(address, client_id, nagle).await?))
        } else {
            None
        };

        let mut connections = BTreeMap::new();
        let mut primary_account = None;

        for client in once(&live_client).chain(&paper_client) {
            client.next_valid_order_id().await?;

            for ib_account in client.managed_accounts().await? {
                let account = account_store.get(&ib_account).await?;

                info!(%account, %ib_account, "interactive brokers account registered");

                primary_account = primary_account.or(Some(account));

                connections.insert(
                    account,
                    AccountConnection {
                        client: client.clone(),
                        ib_account,
                    },
                );
            }
        }

        Ok(Self {
            live_client,
            paper_client,
            primary_account: primary_account
                .ok_or_else(|| ExternalBrokerClientError::new("no managed account on gateways"))?,
            connections,
            cache,
            news_providers,
        })
    }

    fn connection(&self, account: Uuid) -> Result<&AccountConnection, ExternalBrokerClientError> {
        self.connections.get(&account).ok_or_else(|| {
            ExternalBrokerClientError::new(format!("account {account} not configured"))
        })
    }

    fn build_order(
        account: &str,
        side: OrderSide,
        r#type: OrderType,
        quantity: Decimal,
        time_in_force: TimeInForce,
        what_if: bool,
    ) -> Result<Order, ExternalBrokerClientError> {
        let quantity = quantity.try_into().map_err(|error| {
            ExternalBrokerClientError::new(format!("invalid quantity: {error}"))
        })?;

        Ok(Order {
            account: account.to_owned(),
            tif: encode_time_in_force(time_in_force),
            what_if,
            ..match r#type {
                OrderType::Limit { price } => limit_order(
                    encode_order_side(side),
                    quantity,
                    price.try_into().map_err(|error| {
                        ExternalBrokerClientError::new(format!("invalid limit price: {error}"))
                    })?,
                ),
                OrderType::Market => market_order(encode_order_side(side), quantity),
            }
        })
    }

    fn tick_stream(
        subscription: Subscription<TickTypes>,
    ) -> impl Stream<Item = Result<TickSet, ExternalBrokerClientError>> + Send {
        stream::unfold(subscription, |mut subscription| async move {
            match subscription.next().await? {
                Ok(SubscriptionItem::Data(TickTypes::SnapshotEnd)) => None,
                Ok(SubscriptionItem::Data(types)) => {
                    Some((Self::convert_ticks(types), subscription))
                }
                Ok(SubscriptionItem::Notice(notice)) => Some((
                    process_notice(&notice, "market data").map(|()| TickSet::default()),
                    subscription,
                )),
                Err(error) => Some((Err(error.into()), subscription)),
            }
        })
    }

    fn convert_ticks(types: TickTypes) -> Result<TickSet, ExternalBrokerClientError> {
        macro_rules! try_tick_type {
            ($type:expr) => {
                match decode_tick_type($type) {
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
            TickTypes::Generic(tick) => {
                prices.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    Decimal::try_from(tick.value)?,
                    now,
                ));
            }
            TickTypes::String(tick) if tick.tick_type == TickType::RtVolume => {
                if let Some(vwap) = parse_realtime_volume_vwap(&tick.value)? {
                    prices.push(Tick::new(mafty::TickType::Vwap, vwap, now));
                }
            }
            TickTypes::Price(_)
            | TickTypes::PriceSize(_)
            | TickTypes::String(_)
            | TickTypes::OptionComputation(_)
            | TickTypes::SnapshotEnd
            | TickTypes::RequestParameters(_)
            | TickTypes::MarketDataType(_) => {}
        }

        Ok(TickSet::new(prices, sizes))
    }
}

fn parse_realtime_volume_vwap(value: &str) -> Result<Option<Decimal>, ExternalBrokerClientError> {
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

fn decode_currency(currency: &ibapi::contracts::Currency) -> Result<Currency, CurrencyError> {
    currency.to_string().parse()
}

impl From<TickTypeError> for ExternalBrokerClientError {
    fn from(error: TickTypeError) -> Self {
        Self::new(error)
    }
}

const fn decode_tick_type(tick_type: TickType) -> Result<mafty::TickType, TickTypeError> {
    use mafty::TickType as Domain;

    match tick_type {
        TickType::Open | TickType::DelayedOpen => Ok(Domain::Open),
        TickType::High | TickType::DelayedHigh => Ok(Domain::High),
        TickType::Low | TickType::DelayedLow => Ok(Domain::Low),
        TickType::Close | TickType::DelayedClose => Ok(Domain::Close),
        TickType::Last | TickType::LastSize | TickType::DelayedLast | TickType::DelayedLastSize => {
            Ok(Domain::Last)
        }
        TickType::Bid | TickType::BidSize | TickType::DelayedBid | TickType::DelayedBidSize => {
            Ok(Domain::Bid)
        }
        TickType::Ask | TickType::AskSize | TickType::DelayedAsk | TickType::DelayedAskSize => {
            Ok(Domain::Ask)
        }
        TickType::High13Week => Ok(Domain::ThirteenWeekHigh),
        TickType::Low13Week => Ok(Domain::ThirteenWeekLow),
        TickType::High26Week => Ok(Domain::TwentySixWeekHigh),
        TickType::Low26Week => Ok(Domain::TwentySixWeekLow),
        TickType::High52Week => Ok(Domain::FiftyTwoWeekHigh),
        TickType::Low52Week => Ok(Domain::FiftyTwoWeekLow),
        TickType::Volume | TickType::DelayedVolume => Ok(Domain::Volume),
        TickType::AvgVolume => Ok(Domain::AverageVolume),
        TickType::OptionHistoricalVol => Ok(Domain::HistoricalVolatility),
        TickType::OptionImpliedVol => Ok(Domain::ImpliedVolatility),
        TickType::ShortTermVolume3Min => Ok(Domain::ThreeMinuteVolume),
        TickType::ShortTermVolume5Min => Ok(Domain::FiveMinuteVolume),
        TickType::ShortTermVolume10Min => Ok(Domain::TenMinuteVolume),
        _ => Err(TickTypeError::Unsupported(tick_type)),
    }
}

#[async_trait]
impl ExternalBrokerClient for InteractiveBrokersExternalBrokerClient {
    fn is_paper(&self, account: Uuid) -> Result<bool, ExternalBrokerClientError> {
        Ok(is_paper_account(&self.connection(account)?.ib_account))
    }

    fn has_account(&self, account: Uuid) -> bool {
        self.connections.contains_key(&account)
    }

    async fn contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, ExternalBrokerClientError> {
        debug!(symbol, %currency, exchange, "listing contracts");

        let mut builder = Contract::stock(symbol).in_currency(currency.to_string());

        if let Some(exchange) = exchange {
            builder = builder.on_exchange(exchange);
        }

        self.connection(self.primary_account)?
            .client
            .contract_details(&builder.build())
            .await?
            .iter()
            .map(|details| {
                Ok(ContractValue::new(
                    details.contract.symbol.to_string(),
                    decode_currency(&details.contract.currency)?,
                    details.contract.exchange.to_string(),
                ))
            })
            .collect()
    }

    async fn cash(
        &self,
        account: Uuid,
    ) -> Result<BTreeMap<Currency, Decimal>, ExternalBrokerClientError> {
        debug!("fetching cash balances");

        let connection = self.connection(account)?;
        let mut subscription = connection
            .client
            .account_summary(&AccountGroup::from("All"), &LEDGER_TAGS)
            .await?;

        // Interactive Brokers allows only two account summary subscriptions at a time
        // and keeps each one open until it is explicitly cancelled. Relying on
        // the subscription being dropped is not enough because the cancellation
        // is then sent without ordering or delivery guarantees, so cancel it
        // here on every exit path before returning.
        let result: Result<_, ExternalBrokerClientError> = async {
            let mut cash = BTreeMap::new();
            let mut skipped_tags = BTreeSet::default();

            while let Some(item) = subscription.next().await.transpose()? {
                match item {
                    SubscriptionItem::Data(AccountSummaryResult::Summary(summary))
                        if summary.tag.as_str() == CASH_BALANCE_TAG
                            && summary.account == connection.ib_account =>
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
                    SubscriptionItem::Data(AccountSummaryResult::Summary(summary)) => {
                        skipped_tags.insert(summary.tag);
                    }
                    SubscriptionItem::Data(AccountSummaryResult::End) => break,
                    SubscriptionItem::Notice(notice) => process_notice(&notice, "account summary")?,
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
        .await;

        subscription.cancel().await;

        result
    }

    async fn positions(
        &self,
        account: Uuid,
    ) -> Result<BTreeMap<ContractValue, Position>, ExternalBrokerClientError> {
        debug!("fetching positions");

        let connection = self.connection(account)?;
        let mut subscription = connection.client.positions().await?;
        let mut positions = BTreeMap::new();

        while let Some(item) = subscription.next().await.transpose()? {
            match item {
                SubscriptionItem::Data(PositionUpdate::PositionEnd) => break,
                SubscriptionItem::Data(PositionUpdate::Position(position))
                    if position.account == connection.ib_account =>
                {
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
                            decode_currency(&contract.currency)?,
                            contract.exchange.to_string(),
                        ),
                        Position::new(
                            position.position.try_into()?,
                            position.average_cost.try_into()?,
                        ),
                    );
                }
                SubscriptionItem::Data(PositionUpdate::Position(_)) => {}
                SubscriptionItem::Notice(notice) => process_notice(&notice, "positions")?,
            }
        }

        Ok(positions)
    }

    async fn subscribe_market_data(
        &self,
        contract: &mafty::Contract,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<TickSet, ExternalBrokerClientError>> + Send>>,
        ExternalBrokerClientError,
    > {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            "subscribing to market data"
        );

        let contract = build_contract(contract);
        let client = &self.connection(self.primary_account)?.client;

        Ok(Box::pin(
            Self::tick_stream(client.market_data(&contract).snapshot().subscribe().await?).chain(
                Self::tick_stream(
                    client
                        .market_data(&contract)
                        .generic_ticks(&GENERIC_TICKS)
                        .subscribe()
                        .await?,
                ),
            ),
        ))
    }

    async fn subscribe_market_depth(
        &self,
        contract: &mafty::Contract,
        levels: usize,
    ) -> Result<MarketDepthStream, ExternalBrokerClientError> {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            levels,
            "subscribing to market depth",
        );

        Ok(market_depth_stream(
            self.connection(self.primary_account)?
                .client
                .market_depth(&build_contract(contract), levels.try_into()?)
                .smart_depth(SmartDepth::Yes)
                .subscribe()
                .await?,
        ))
    }

    async fn subscribe_news(&self) -> Result<Option<NewsArticleStream>, ExternalBrokerClientError> {
        if self.news_providers.is_empty() {
            debug!("skipping news subscription");
            return Ok(None);
        }

        debug!("subscribing to news");

        Ok(Some(
            broad_tape_news_stream(
                self.connection(self.primary_account)?.client.clone(),
                &self.news_providers,
            )
            .await?,
        ))
    }

    async fn subscribe_contract_news(
        &self,
        contract: &mafty::Contract,
    ) -> Result<NewsArticleStream, ExternalBrokerClientError> {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            "subscribing to contract news",
        );

        contract_news_stream(
            self.connection(self.primary_account)?.client.clone(),
            &build_contract(contract),
        )
        .await
    }

    async fn order_results(&self) -> Result<OrderResultStream, ExternalBrokerClientError> {
        debug!("subscribing to order updates");

        let accounts = Arc::new(
            self.connections
                .iter()
                .map(|(account, connection)| (connection.ib_account.clone(), *account))
                .collect::<BTreeMap<_, _>>(),
        );

        let mut streams = vec![];

        for (client, namespace) in once((&self.live_client, "live"))
            .chain(self.paper_client.as_ref().map(|client| (client, "paper")))
        {
            streams.push(Box::pin(convert_order_updates(
                client.order_update_stream().await?,
                self.cache.clone(),
                namespace.into(),
                ORDER_UPDATE_STATE_TTL,
                accounts.clone(),
            )));
        }

        Ok(Box::pin(stream::select_all(streams)))
    }

    async fn submit_order(
        &self,
        account: Uuid,
        order: &mafty::Order,
        contract: &mafty::Contract,
    ) -> Result<ExternalOrder, ExternalBrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "submitting order");

        let connection = self.connection(account)?;
        let order_id = connection.client.next_order_id();
        let mut subscription = connection
            .client
            .place_order(
                order_id,
                &build_contract(contract),
                &Self::build_order(
                    &connection.ib_account,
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

        while let Some(item) = subscription.next().await.transpose()? {
            match item {
                SubscriptionItem::Data(PlaceOrder::OpenOrder(order)) => {
                    info!(
                        order_id = order.order_id,
                        status = order.order_state.status.as_str(),
                        "order submission open",
                    );

                    status = Some(order.order_state.status);
                    metadata = Some(json!({
                        "perm_id": order.order.perm_id,
                        "parent_id": order.order.parent_id,
                        "client_id": order.order.client_id,
                        "status": order.order_state.status.as_str(),
                    }));
                }
                SubscriptionItem::Data(PlaceOrder::OrderStatus(order)) => {
                    info!(
                        filled = order.filled,
                        order_id = order.order_id,
                        perm_id = order.perm_id,
                        status = order.status.as_str(),
                        "order submission status",
                    );

                    status = Some(order.status);
                    metadata = Some(json!({
                        "perm_id": order.perm_id,
                        "parent_id": order.parent_id,
                        "client_id": order.client_id,
                        "status": order.status.as_str(),
                    }));
                }
                SubscriptionItem::Notice(notice) => process_notice(&notice, "order submission")?,
                SubscriptionItem::Data(
                    PlaceOrder::CommissionReport(_) | PlaceOrder::ExecutionData(_),
                ) => {}
            }

            // Break a loop as soon as an order ends up in a submission success or failure
            // state. The TWS API does not stop the subscription stream even after
            // cancellation on some occasions.
            if status.is_some_and(is_submitted_status) {
                break;
            }
        }

        if status.is_some_and(is_submitted_status) {
            Ok(ExternalOrder::new(
                order_id.to_string(),
                BrokerKind::InteractiveBrokers,
                metadata.ok_or_else(|| {
                    ExternalBrokerClientError::new(format!(
                        "metadata missing for order {}",
                        order.id()
                    ))
                })?,
            ))
        } else {
            Err(ExternalBrokerClientError::new(format!(
                "submission failed for order {}: {}",
                order.id(),
                status.map(|status| status.as_str()).unwrap_or_default()
            )))
        }
    }

    async fn cancel_order(
        &self,
        account: Uuid,
        external_id: &str,
    ) -> Result<(), ExternalBrokerClientError> {
        debug!(external_id, "cancelling order");

        // The cancellation is dispatched on submission, so the resulting update
        // subscription is intentionally dropped without awaiting confirmation.
        let _ = self
            .connection(account)?
            .client
            .cancel_order(
                external_id.parse().map_err(|error| {
                    ExternalBrokerClientError::new(format!("invalid order id: {error}"))
                })?,
                "",
            )
            .await?;

        Ok(())
    }

    async fn analyze_order(
        &self,
        account: Uuid,
        order: &OrderValue,
        contract: &mafty::Contract,
    ) -> Result<OrderAnalysis, ExternalBrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "analyzing order");

        let connection = self.connection(account)?;
        let order_id = connection.client.next_order_id();
        let subscription = connection
            .client
            .place_order(
                order_id,
                &build_contract(contract),
                &Self::build_order(
                    &connection.ib_account,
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

async fn connect(address: &str, client_id: i32, nagle: bool) -> Result<Client, ibapi::Error> {
    Client::builder()
        .address(address)
        .client_id(client_id)
        .tcp_no_delay(!nagle)
        .connect()
        .await
}

fn build_contract(contract: &mafty::Contract) -> Contract {
    // We ignore exchanges specified in orders for smart routing by IB.
    Contract::stock(contract.symbol())
        .in_currency(contract.currency().to_string())
        .build()
}

async fn wait_for_analysis(
    order_id: i32,
    mut subscription: Subscription<PlaceOrder>,
) -> Result<OrderAnalysis, ExternalBrokerClientError> {
    while let Some(item) = subscription.next().await.transpose()? {
        match item {
            SubscriptionItem::Data(PlaceOrder::OpenOrder(data)) => {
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
                    Err(ExternalBrokerClientError::new(
                        data.order_state.reject_reason,
                    ))
                };
            }
            SubscriptionItem::Notice(notice) => {
                process_notice(&notice, &format!("what-if order {order_id}"))?
            }
            SubscriptionItem::Data(PlaceOrder::OrderStatus(_)) => {
                warn!(order_id, "skipping order status for what-if order");
            }
            SubscriptionItem::Data(PlaceOrder::ExecutionData(_)) => {
                warn!(order_id, "skipping execution data for what-if order");
            }
            SubscriptionItem::Data(PlaceOrder::CommissionReport(_)) => {
                warn!(order_id, "skipping commission report for what-if order");
            }
        }
    }

    Err(ExternalBrokerClientError::new(format!(
        "what-if order {order_id} subscription closed",
    )))
}

const fn encode_order_side(side: OrderSide) -> Action {
    match side {
        OrderSide::Buy => Action::Buy,
        OrderSide::Sell => Action::Sell,
    }
}

const fn encode_time_in_force(time_in_force: TimeInForce) -> IbTimeInForce {
    match time_in_force {
        TimeInForce::Day => IbTimeInForce::Day,
        TimeInForce::FillOrKill => IbTimeInForce::FillOrKill,
        TimeInForce::ImmediateOrCancel => IbTimeInForce::ImmediateOrCancel,
    }
}

impl From<ibapi::Error> for ExternalBrokerClientError {
    fn from(error: ibapi::Error) -> Self {
        Self::new(error)
    }
}

fn is_paper_account(account_id: &str) -> bool {
    account_id.starts_with('D')
}

fn is_submitted_status(status: OrderStatusKind) -> bool {
    SUBMITTED_ORDER_STATUSES.contains(&status)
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

    mod submission {
        use super::super::is_submitted_status;
        use ibapi::orders::OrderStatusKind;

        #[test]
        fn accept_filled_status() {
            assert!(is_submitted_status(OrderStatusKind::Filled));
        }

        #[test]
        fn accept_submitted_status() {
            assert!(is_submitted_status(OrderStatusKind::Submitted));
        }

        #[test]
        fn reject_cancelled_status() {
            assert!(!is_submitted_status(OrderStatusKind::Cancelled));
        }
    }

    #[test]
    fn convert_buy_side() {
        assert!(matches!(encode_order_side(OrderSide::Buy), Action::Buy));
    }

    #[test]
    fn convert_sell_side() {
        assert!(matches!(encode_order_side(OrderSide::Sell), Action::Sell));
    }

    #[test]
    fn convert_price_tick() {
        assert_eq!(decode_tick_type(TickType::Open), Ok(mafty::TickType::Open),);
    }

    #[test]
    fn convert_size_tick() {
        assert_eq!(
            decode_tick_type(TickType::Volume),
            Ok(mafty::TickType::Volume),
        );
        assert_eq!(
            decode_tick_type(TickType::AvgVolume),
            Ok(mafty::TickType::AverageVolume),
        );
        assert_eq!(
            decode_tick_type(TickType::LastSize),
            Ok(mafty::TickType::Last),
        );
        assert_eq!(
            decode_tick_type(TickType::ShortTermVolume3Min),
            Ok(mafty::TickType::ThreeMinuteVolume),
        );
        assert_eq!(
            decode_tick_type(TickType::ShortTermVolume5Min),
            Ok(mafty::TickType::FiveMinuteVolume),
        );
        assert_eq!(
            decode_tick_type(TickType::ShortTermVolume10Min),
            Ok(mafty::TickType::TenMinuteVolume),
        );
    }

    #[test]
    fn convert_generic_tick() {
        assert_eq!(
            decode_tick_type(TickType::OptionHistoricalVol),
            Ok(mafty::TickType::HistoricalVolatility),
        );
        assert_eq!(
            decode_tick_type(TickType::OptionImpliedVol),
            Ok(mafty::TickType::ImpliedVolatility),
        );
    }

    #[test]
    fn convert_delayed_tick() {
        assert_eq!(
            decode_tick_type(TickType::DelayedOpen),
            Ok(mafty::TickType::Open)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedClose),
            Ok(mafty::TickType::Close),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedBid),
            Ok(mafty::TickType::Bid)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedAsk),
            Ok(mafty::TickType::Ask)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedLast),
            Ok(mafty::TickType::Last)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedBidSize),
            Ok(mafty::TickType::Bid),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedAskSize),
            Ok(mafty::TickType::Ask),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedLastSize),
            Ok(mafty::TickType::Last),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedVolume),
            Ok(mafty::TickType::Volume),
        );
    }

    #[test]
    fn reject_unknown_tick() {
        assert!(decode_tick_type(TickType::Halted).is_err());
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
            let ticks = InteractiveBrokersExternalBrokerClient::convert_ticks(TickTypes::String(
                TickString {
                    tick_type: TickType::RtVolume,
                    value: "150.10;100;1700000000000;1000000;150.05;true".into(),
                },
            ))
            .unwrap();

            assert_eq!(ticks.prices().len(), 1);
            assert_eq!(ticks.prices()[0].r#type(), mafty::TickType::Vwap);
            assert_eq!(ticks.prices()[0].value(), Decimal::new(15005, 2));
            assert!(ticks.sizes().is_empty());
        }

        #[test]
        fn skip_non_realtime_volume_string_ticks() {
            let ticks = InteractiveBrokersExternalBrokerClient::convert_ticks(TickTypes::String(
                TickString {
                    tick_type: TickType::LastTimestamp,
                    value: "1700000000".into(),
                },
            ))
            .unwrap();

            assert!(ticks.prices().is_empty());
            assert!(ticks.sizes().is_empty());
        }
    }

    #[cfg(feature = "interactive-brokers-test")]
    mod integration {
        use super::*;
        use crate::{TursoAccountStore, store::turso::create_test_database};
        use futures::StreamExt;
        use mafty::{ClockTimer, ContractId, MemoryCache};
        use tokio::time::timeout;
        use uuid::Uuid;

        const GATEWAY_ADDRESS: &str = "127.0.0.1:4002";

        async fn create_client(client_id: i32) -> (InteractiveBrokersExternalBrokerClient, Uuid) {
            let account_store =
                TursoAccountStore::new(create_test_database().await, Arc::new(ClockTimer::new()));
            let client = InteractiveBrokersExternalBrokerClient::try_new(
                GATEWAY_ADDRESS,
                None,
                client_id,
                &account_store,
                false,
                Arc::new(MemoryCache::new()),
                BTreeSet::new(),
            )
            .await
            .unwrap();
            let account = *client.connections.keys().next().unwrap();

            (client, account)
        }

        #[tokio::test]
        async fn connect() {
            create_client(100).await;
        }

        #[tokio::test]
        async fn fetch_cash() {
            let (client, account) = create_client(101).await;

            assert!(
                client
                    .cash(account)
                    .await
                    .unwrap()
                    .values()
                    .all(|&value| value >= Decimal::ZERO)
            );
        }

        #[tokio::test]
        async fn fetch_cash_repeatedly() {
            let (client, account) = create_client(105).await;

            // Interactive Brokers allows only two account summary subscriptions at a time,
            // so fetching cash balances more times than that succeeds only when
            // each subscription is cancelled before the next request.
            for _ in 0..5 {
                client.cash(account).await.unwrap();
            }
        }

        #[tokio::test]
        async fn fetch_positions() {
            let (client, account) = create_client(104).await;

            assert!(client.positions(account).await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn subscribe_market_data_stream() {
            let (client, _) = create_client(102).await;
            let mut stream = client
                .subscribe_market_data(&mafty::Contract::restore(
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
            let (client, _) = create_client(103).await;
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
