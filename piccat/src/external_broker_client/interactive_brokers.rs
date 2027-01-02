//! A broker client for the Interactive Brokers TWS API.

mod account_summary;
mod cache_key;
mod contract_rule;
mod date_time;
mod gap;
mod market_depth;
mod news;
mod notice;
mod order_event;
mod trading_day;

use self::{
    account_summary::{buying_power, cash_balance, settled_cash, subscribe_account_summary},
    contract_rule::contract_rule,
    gap::convert_gap,
    market_depth::market_depth_stream,
    news::{broad_tape_news_stream, contract_news_stream},
    notice::process_notice,
    order_event::order_event_stream,
    trading_day::convert_trading_days,
};
use super::{ContractRule, ExternalBrokerClient, ExternalBrokerClientError, ExternalOrder};
use crate::{
    AccountId,
    account_store::AccountStore,
    external_broker_client::{MarketDepthStream, NewsArticleStream, OrderEventStream},
};
use alloc::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use async_trait::async_trait;
use core::{iter::once, pin::Pin, time::Duration};
use futures::{Stream, StreamExt, stream};
use ibapi::{
    Client,
    accounts::PositionUpdate,
    contracts::{Contract, SecurityType, tick_types::TickType},
    market_data::{
        SmartDepth,
        realtime::{GenericTick, TickTypes},
    },
    orders::{
        Action, Order, OrderState, OrderStatusKind, PlaceOrder, TimeInForce as IbTimeInForce,
        order_builder::{limit_order, market_order},
    },
    subscriptions::{Subscription, SubscriptionItem},
};
use jiff::Timestamp;
use piccat_core::{
    BrokerKind, Cache, ContractValue, Currency, CurrencyError, Money, OrderAnalysis, OrderSide,
    OrderType, OrderValue, PermanentJobProcessor, Position, Tick, TickSet, TimeInForce, TradingDay,
};
use rust_decimal::Decimal;
use serde_json::json;
use thiserror::Error;
use tracing::{debug, info, warn};

const GENERIC_TICKS: [GenericTick; 6] = [
    GenericTick::OPTION_HISTORICAL_VOLATILITY,
    GenericTick::OPTION_IMPLIED_VOLATILITY,
    GenericTick::MISC_STATS,
    GenericTick::RT_VOLUME,
    GenericTick::IB_DIVIDENDS,
    GenericTick::SHORT_TERM_VOLUME,
];
const REALTIME_VOLUME_VWAP_INDEX: usize = 4;
const CANCELLED_ORDER_STATUSES: &[OrderStatusKind] =
    &[OrderStatusKind::ApiCancelled, OrderStatusKind::Cancelled];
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
    connections: BTreeMap<AccountId, AccountConnection>,
    live_client: Arc<Client>,
    paper_client: Option<Arc<Client>>,
    primary_account: AccountId,
    cache: Arc<dyn Cache + Send + Sync>,
    news_providers: BTreeSet<String>,
}

impl InteractiveBrokersExternalBrokerClient {
    /// Creates a broker client.
    #[expect(clippy::too_many_arguments)]
    pub async fn try_new(
        live_address: &str,
        paper_address: Option<&str>,
        client_id: i32,
        account_store: &(dyn AccountStore + Send + Sync),
        nagle: bool,
        cache: Arc<dyn Cache + Send + Sync>,
        news_providers: BTreeSet<String>,
        permanent_job_processor: &PermanentJobProcessor,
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
                let account = account_store
                    .get(BrokerKind::InteractiveBrokers, &ib_account)
                    .await?;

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

        let primary_account = primary_account
            .ok_or_else(|| ExternalBrokerClientError::new("no managed account on gateways"))?;

        for client in once(&live_client).chain(&paper_client) {
            permanent_job_processor
                .spawn(subscribe_account_summary(client.clone(), cache.clone()))?;
        }

        Ok(Self {
            live_client,
            paper_client,
            primary_account,
            connections,
            cache,
            news_providers,
        })
    }

    fn connection(
        &self,
        account: AccountId,
    ) -> Result<&AccountConnection, ExternalBrokerClientError> {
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
    ) -> Result<Order, ExternalBrokerClientError> {
        let quantity = quantity.try_into().map_err(|error| {
            ExternalBrokerClientError::new(format!("invalid quantity: {error}"))
        })?;

        Ok(Order {
            account: account.to_owned(),
            tif: encode_time_in_force(time_in_force),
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

    fn build_submitted_order(
        account: &str,
        order: &piccat_core::Order,
    ) -> Result<Order, ExternalBrokerClientError> {
        Ok(Order {
            order_ref: order.id().to_string(),
            ..Self::build_order(
                account,
                order.side(),
                order.r#type(),
                order.quantity(),
                order.time_in_force(),
            )?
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
                Ok(SubscriptionItem::Gap(gap)) => {
                    Some((Err(convert_gap(gap, "market data")), subscription))
                }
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

        let now = Timestamp::now();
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
                    prices.push(Tick::new(piccat_core::TickType::Vwap, vwap, now));
                }
            }
            TickTypes::Reroute(reroute) => {
                return Err(ExternalBrokerClientError::new(format!(
                    "market data rerouted to contract {} on {}",
                    reroute.contract_id, reroute.exchange,
                )));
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

#[derive(Debug, Error, PartialEq)]
pub enum TickTypeError {
    #[error("unsupported tick type: {0:?}")]
    Unsupported(TickType),
}

fn decode_currency(currency: &ibapi::contracts::Currency) -> Result<Currency, CurrencyError> {
    currency.to_string().parse()
}

impl From<TickTypeError> for ExternalBrokerClientError {
    fn from(error: TickTypeError) -> Self {
        Self::new(error)
    }
}

const fn decode_tick_type(tick_type: TickType) -> Result<piccat_core::TickType, TickTypeError> {
    use piccat_core::TickType as Domain;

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
    fn broker(&self) -> BrokerKind {
        BrokerKind::InteractiveBrokers
    }

    fn account(&self, broker: BrokerKind, external_account: &str) -> Option<AccountId> {
        if broker != BrokerKind::InteractiveBrokers {
            return None;
        }

        self.connections
            .iter()
            .find(|(_, connection)| connection.ib_account == external_account)
            .map(|(account, _)| *account)
    }

    fn is_paper(&self, account: AccountId) -> Result<bool, ExternalBrokerClientError> {
        Ok(is_paper_account(&self.connection(account)?.ib_account))
    }

    fn has_account(&self, account: AccountId) -> bool {
        self.connections.contains_key(&account)
    }

    async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<ContractValue>, ExternalBrokerClientError> {
        debug!(symbol, %currency, exchange, "finding contracts");

        let mut builder = Contract::stock(symbol).in_currency(currency.to_string());

        if let Some(exchange) = exchange {
            builder = builder.on_exchange(exchange);
        }

        self.connection(self.primary_account)?
            .client
            .contract_details(&builder.build())
            .fetch()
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

    async fn contract_rule(
        &self,
        contract: &ContractValue,
    ) -> Result<ContractRule, ExternalBrokerClientError> {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            "reading contract rule",
        );

        contract_rule(
            &self.connection(self.primary_account)?.client,
            self.cache.as_ref(),
            contract,
        )
        .await
    }

    async fn trading_days(
        &self,
        contract: &ContractValue,
    ) -> Result<Vec<TradingDay>, ExternalBrokerClientError> {
        debug!(
            symbol = contract.symbol(),
            currency = %contract.currency(),
            exchange = contract.exchange(),
            "fetching trading days",
        );

        convert_trading_days(
            &self
                .connection(self.primary_account)?
                .client
                .contract_details(&Contract {
                    // Trading hours differ between exchanges.
                    exchange: contract.exchange().into(),
                    ..build_contract(contract)
                })
                .fetch()
                .await?,
        )
    }

    async fn cash(
        &self,
        account: AccountId,
    ) -> Result<BTreeMap<Currency, Decimal>, ExternalBrokerClientError> {
        debug!("reading cash balances");

        let balances =
            cash_balance(self.cache.as_ref(), &self.connection(account)?.ib_account).await?;

        if balances.is_empty() {
            Err(ExternalBrokerClientError::new(
                "cash balances not available",
            ))
        } else {
            Ok(balances)
        }
    }

    async fn settled_cash(
        &self,
        account: AccountId,
    ) -> Result<Option<Money>, ExternalBrokerClientError> {
        debug!("reading settled cash");

        settled_cash(self.cache.as_ref(), &self.connection(account)?.ib_account).await
    }

    async fn buying_power(&self, account: AccountId) -> Result<Money, ExternalBrokerClientError> {
        debug!("reading buying power");

        buying_power(self.cache.as_ref(), &self.connection(account)?.ib_account).await
    }

    async fn positions(
        &self,
        account: AccountId,
    ) -> Result<BTreeMap<ContractValue, Position>, ExternalBrokerClientError> {
        debug!("fetching positions");

        let connection = self.connection(account)?;
        let mut subscription = connection.client.positions().await?;
        let mut positions = BTreeMap::new();

        while let Some(item) = subscription.next().await.transpose()? {
            match item {
                SubscriptionItem::Data(PositionUpdate::End) => break,
                SubscriptionItem::Data(PositionUpdate::Position(position))
                    if position.account == connection.ib_account =>
                {
                    let contract = &position.contract;

                    if contract.security_type != Some(SecurityType::Stock) {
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
                SubscriptionItem::Gap(gap) => return Err(convert_gap(gap, "positions")),
            }
        }

        Ok(positions)
    }

    async fn subscribe_market_data(
        &self,
        contract: &ContractValue,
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

        // TODO Subscribe to tick-by-tick trades to receive every trade.
        Ok(Box::pin(Self::tick_stream(
            client
                .market_data(&contract)
                .generic_ticks(GENERIC_TICKS)
                .subscribe()
                .await?,
        )))
    }

    async fn subscribe_market_depth(
        &self,
        contract: &ContractValue,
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
        contract: &ContractValue,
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

    async fn order_events(&self) -> Result<OrderEventStream, ExternalBrokerClientError> {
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
            streams.push(order_event_stream(
                client.clone(),
                client.order_update_stream().await?,
                self.cache.clone(),
                namespace.into(),
                ORDER_UPDATE_STATE_TTL,
                accounts.clone(),
            ));
        }

        Ok(Box::pin(stream::select_all(streams)))
    }

    async fn submit_order(
        &self,
        account: AccountId,
        order: &piccat_core::Order,
        contract: &ContractValue,
    ) -> Result<ExternalOrder, ExternalBrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "submitting order");

        let connection = self.connection(account)?;
        let order_id = connection.client.next_order_id();
        let mut subscription = connection
            .client
            .place_order(
                order_id,
                &build_contract(contract),
                &Self::build_submitted_order(&connection.ib_account, order)?,
            )
            .await?;

        let mut metadata = None;
        let mut status = None;

        while let Some(item) = subscription.next().await.transpose()? {
            match item {
                SubscriptionItem::Data(PlaceOrder::OpenOrder(order)) => {
                    info!(
                        order_id = order.order.order_id,
                        status = order.order_state.status.as_str(),
                        "order submission open",
                    );

                    metadata = Some(json!({
                        "perm_id": order.order.perm_id,
                        "parent_id": order.order.parent_id,
                        "client_id": order.order.client_id,
                        "status": order.order_state.status.as_str(),
                    }));
                    status = Some(order.order_state.status);
                }
                SubscriptionItem::Data(PlaceOrder::OrderStatus(order)) => {
                    info!(
                        filled = order.filled,
                        order_id = order.order_id,
                        perm_id = order.perm_id,
                        status = order.status.as_str(),
                        "order submission status",
                    );

                    metadata = Some(json!({
                        "perm_id": order.perm_id,
                        "parent_id": order.parent_id,
                        "client_id": order.client_id,
                        "status": order.status.as_str(),
                    }));
                    status = Some(order.status);
                }
                SubscriptionItem::Notice(notice) => process_notice(&notice, "order submission")?,
                SubscriptionItem::Gap(gap) => return Err(convert_gap(gap, "order submission")),
                SubscriptionItem::Data(
                    PlaceOrder::CommissionAndFeesReport(_) | PlaceOrder::ExecutionData(_),
                ) => {}
            }

            // Break a loop as soon as an order ends up in a submission success or failure
            // state. The subscription stream stays open even after cancellation.
            if status.as_ref().is_some_and(ends_submission) {
                break;
            }
        }

        if status.as_ref().is_some_and(is_submitted_status) {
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
                status
                    .as_ref()
                    .map(OrderStatusKind::as_str)
                    .unwrap_or_default()
            )))
        }
    }

    async fn cancel_order(
        &self,
        account: AccountId,
        external_id: &str,
    ) -> Result<(), ExternalBrokerClientError> {
        debug!(external_id, "cancelling order");

        // The cancellation is dispatched on submission, so the resulting update
        // subscription is intentionally dropped without awaiting confirmation.
        let _ = self
            .connection(account)?
            .client
            .cancel_order(external_id.parse::<i32>().map_err(|error| {
                ExternalBrokerClientError::new(format!("invalid order id: {error}"))
            })?)
            .await?;

        Ok(())
    }

    async fn analyze_order(
        &self,
        account: AccountId,
        order: &OrderValue,
        contract: &ContractValue,
    ) -> Result<OrderAnalysis, ExternalBrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "analyzing order");

        let connection = self.connection(account)?;
        let order_id = connection.client.next_order_id();

        convert_order_state(
            order_id,
            connection
                .client
                .analyze_order(
                    order_id,
                    &build_contract(contract),
                    &Self::build_order(
                        &connection.ib_account,
                        order.side(),
                        order.r#type(),
                        order.quantity(),
                        order.time_in_force(),
                    )?,
                )
                .await?,
        )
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

fn build_contract(contract: &ContractValue) -> Contract {
    // We ignore exchanges specified in orders for smart routing by IB.
    Contract::stock(contract.symbol())
        .in_currency(contract.currency().to_string())
        .build()
}

fn convert_order_state(
    order_id: i32,
    state: OrderState,
) -> Result<OrderAnalysis, ExternalBrokerClientError> {
    let commission = state
        .commission_and_fees
        .or(state.max_commission_and_fees)
        .or(state.min_commission_and_fees)
        .unwrap_or_default();

    info!(
        commission,
        commission_currency = state.commission_and_fees_currency,
        order_id,
        reject_reason = state.reject_reason,
        warning_text = state.warning_text,
        "open what-if order"
    );

    if state.reject_reason.is_empty() {
        Ok(OrderAnalysis::new(
            Decimal::try_from(commission)?,
            if state.commission_and_fees_currency.is_empty() {
                Default::default()
            } else {
                state.commission_and_fees_currency.parse()?
            },
        ))
    } else {
        Err(ExternalBrokerClientError::new(state.reject_reason))
    }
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

fn is_submitted_status(status: &OrderStatusKind) -> bool {
    SUBMITTED_ORDER_STATUSES.contains(status)
}

fn ends_submission(status: &OrderStatusKind) -> bool {
    is_submitted_status(status) || TERMINAL_ORDER_STATUSES.contains(status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ibapi::market_data::realtime::Reroute;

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
        use super::super::{
            InteractiveBrokersExternalBrokerClient, ends_submission, is_submitted_status,
        };
        use crate::test::sample_time;
        use ibapi::orders::OrderStatusKind;
        use piccat_core::{ContractId, Order, OrderSide, OrderType, TimeInForce};
        use rust_decimal::Decimal;
        use uuid::Uuid;

        #[test]
        fn accept_filled_status() {
            assert!(is_submitted_status(&OrderStatusKind::Filled));
        }

        #[test]
        fn accept_submitted_status() {
            assert!(is_submitted_status(&OrderStatusKind::Submitted));
        }

        #[test]
        fn reject_cancelled_status() {
            assert!(!is_submitted_status(&OrderStatusKind::Cancelled));
        }

        #[test]
        fn reject_unknown_status() {
            assert!(!is_submitted_status(&OrderStatusKind::Unknown(
                "Foo".into()
            )));
        }

        #[test]
        fn end_on_submitted_status() {
            assert!(ends_submission(&OrderStatusKind::Submitted));
        }

        #[test]
        fn end_on_cancelled_status() {
            assert!(ends_submission(&OrderStatusKind::Cancelled));
        }

        #[test]
        fn continue_on_pending_status() {
            assert!(!ends_submission(&OrderStatusKind::PendingSubmit));
        }

        #[test]
        fn continue_on_unknown_status() {
            assert!(!ends_submission(&OrderStatusKind::Unknown("Foo".into())));
        }

        #[test]
        fn set_order_reference() {
            let order = Order::new(
                Uuid::now_v7(),
                ContractId::new(1),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(1, 0),
                TimeInForce::Day,
                sample_time(),
            );

            assert_eq!(
                InteractiveBrokersExternalBrokerClient::build_submitted_order("DU0000000", &order)
                    .unwrap()
                    .order_ref,
                order.id().to_string(),
            );
        }
    }

    mod analysis {
        use super::*;

        #[test]
        fn convert_commission() {
            assert_eq!(
                convert_order_state(
                    1,
                    OrderState {
                        commission_and_fees: Some(1.25),
                        commission_and_fees_currency: "EUR".into(),
                        ..Default::default()
                    },
                )
                .unwrap(),
                OrderAnalysis::new(Decimal::new(125, 2), Currency::Eur),
            );
        }

        #[test]
        fn convert_commission_without_currency() {
            assert_eq!(
                convert_order_state(
                    1,
                    OrderState {
                        commission_and_fees: Some(1.25),
                        ..Default::default()
                    },
                )
                .unwrap(),
                OrderAnalysis::new(Decimal::new(125, 2), Currency::default()),
            );
        }

        #[test]
        fn convert_commission_with_bounds() {
            assert_eq!(
                convert_order_state(
                    1,
                    OrderState {
                        commission_and_fees: Some(1.25),
                        min_commission_and_fees: Some(0.5),
                        max_commission_and_fees: Some(2.5),
                        commission_and_fees_currency: "EUR".into(),
                        ..Default::default()
                    },
                )
                .unwrap(),
                OrderAnalysis::new(Decimal::new(125, 2), Currency::Eur),
            );
        }

        #[test]
        fn convert_maximum_commission() {
            assert_eq!(
                convert_order_state(
                    1,
                    OrderState {
                        min_commission_and_fees: Some(0.5),
                        max_commission_and_fees: Some(2.5),
                        commission_and_fees_currency: "EUR".into(),
                        ..Default::default()
                    },
                )
                .unwrap(),
                OrderAnalysis::new(Decimal::new(25, 1), Currency::Eur),
            );
        }

        #[test]
        fn convert_minimum_commission() {
            assert_eq!(
                convert_order_state(
                    1,
                    OrderState {
                        min_commission_and_fees: Some(0.5),
                        commission_and_fees_currency: "EUR".into(),
                        ..Default::default()
                    },
                )
                .unwrap(),
                OrderAnalysis::new(Decimal::new(5, 1), Currency::Eur),
            );
        }

        #[test]
        fn convert_missing_commission() {
            assert_eq!(
                convert_order_state(1, OrderState::default()).unwrap(),
                OrderAnalysis::new(Decimal::ZERO, Currency::default()),
            );
        }

        #[test]
        fn reject_order_with_reject_reason() {
            assert_eq!(
                convert_order_state(
                    1,
                    OrderState {
                        commission_and_fees: Some(1.25),
                        reject_reason: "insufficient funds".into(),
                        ..Default::default()
                    },
                )
                .unwrap_err()
                .to_string(),
                "insufficient funds",
            );
        }

        #[test]
        fn reject_unknown_currency() {
            assert_eq!(
                convert_order_state(
                    1,
                    OrderState {
                        commission_and_fees: Some(1.25),
                        commission_and_fees_currency: "XYZ".into(),
                        ..Default::default()
                    },
                )
                .unwrap_err()
                .to_string(),
                "unknown currency: XYZ",
            );
        }

        #[test]
        fn reject_non_finite_commission() {
            for commission in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
                assert!(
                    convert_order_state(
                        1,
                        OrderState {
                            commission_and_fees: Some(commission),
                            ..Default::default()
                        },
                    )
                    .is_err()
                );
            }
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
        assert_eq!(
            decode_tick_type(TickType::Open),
            Ok(piccat_core::TickType::Open),
        );
    }

    #[test]
    fn convert_size_tick() {
        assert_eq!(
            decode_tick_type(TickType::Volume),
            Ok(piccat_core::TickType::Volume),
        );
        assert_eq!(
            decode_tick_type(TickType::AvgVolume),
            Ok(piccat_core::TickType::AverageVolume),
        );
        assert_eq!(
            decode_tick_type(TickType::LastSize),
            Ok(piccat_core::TickType::Last),
        );
        assert_eq!(
            decode_tick_type(TickType::ShortTermVolume3Min),
            Ok(piccat_core::TickType::ThreeMinuteVolume),
        );
        assert_eq!(
            decode_tick_type(TickType::ShortTermVolume5Min),
            Ok(piccat_core::TickType::FiveMinuteVolume),
        );
        assert_eq!(
            decode_tick_type(TickType::ShortTermVolume10Min),
            Ok(piccat_core::TickType::TenMinuteVolume),
        );
    }

    #[test]
    fn convert_generic_tick() {
        assert_eq!(
            decode_tick_type(TickType::OptionHistoricalVol),
            Ok(piccat_core::TickType::HistoricalVolatility),
        );
        assert_eq!(
            decode_tick_type(TickType::OptionImpliedVol),
            Ok(piccat_core::TickType::ImpliedVolatility),
        );
    }

    #[test]
    fn convert_delayed_tick() {
        assert_eq!(
            decode_tick_type(TickType::DelayedOpen),
            Ok(piccat_core::TickType::Open)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedClose),
            Ok(piccat_core::TickType::Close),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedBid),
            Ok(piccat_core::TickType::Bid)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedAsk),
            Ok(piccat_core::TickType::Ask)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedLast),
            Ok(piccat_core::TickType::Last)
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedBidSize),
            Ok(piccat_core::TickType::Bid),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedAskSize),
            Ok(piccat_core::TickType::Ask),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedLastSize),
            Ok(piccat_core::TickType::Last),
        );
        assert_eq!(
            decode_tick_type(TickType::DelayedVolume),
            Ok(piccat_core::TickType::Volume),
        );
    }

    #[test]
    fn reject_unknown_tick() {
        assert!(decode_tick_type(TickType::Halted).is_err());
    }

    #[test]
    fn reject_reroute() {
        assert_eq!(
            InteractiveBrokersExternalBrokerClient::convert_ticks(TickTypes::Reroute(Reroute {
                contract_id: 42,
                exchange: "SMART".into(),
            }))
            .unwrap_err()
            .to_string(),
            "market data rerouted to contract 42 on SMART",
        );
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
            assert_eq!(ticks.prices()[0].r#type(), piccat_core::TickType::Vwap);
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
        use crate::{
            TursoAccountStore, external_broker_client::OrderEventEntry,
            store::turso::create_test_database,
        };
        use core::future::ready;
        use futures::{StreamExt, TryStreamExt};
        use piccat_core::{
            ClockTimer, ContractId, MemoryCache, Order, OrderEventValue, PermanentJobProcessor,
        };
        use tokio::time::{sleep, timeout};
        use uuid::Uuid;

        const GATEWAY_ADDRESS: &str = "127.0.0.1:4002";

        fn sample_contract() -> ContractValue {
            create_contract("AAPL", Currency::Usd)
        }

        fn create_contract(symbol: &str, currency: Currency) -> ContractValue {
            ContractValue::new(symbol.into(), currency, "SMART".into())
        }

        async fn create_client(
            client_id: i32,
        ) -> (InteractiveBrokersExternalBrokerClient, AccountId) {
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
                &PermanentJobProcessor::new(),
            )
            .await
            .unwrap();
            let account = *client.connections.keys().next().unwrap();

            (client, account)
        }

        // The background account summary subscription populates the cache shortly after
        // connecting, so wait for the first snapshot before reading.
        async fn wait_for_account_summary<T>(read: impl AsyncFn() -> Option<T>) -> T {
            timeout(Duration::from_secs(30), async {
                loop {
                    if let Some(value) = read().await {
                        break value;
                    }

                    sleep(Duration::from_millis(200)).await;
                }
            })
            .await
            .unwrap()
        }

        // A buy order far below the market stays open until its cancellation.
        async fn submit_and_cancel_order(
            client: &InteractiveBrokersExternalBrokerClient,
            account: AccountId,
        ) -> (Order, ExternalOrder) {
            assert!(client.is_paper(account).unwrap());

            let order = Order::new(
                Uuid::now_v7(),
                ContractId::new(0),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::ONE,
                },
                Decimal::ONE,
                TimeInForce::Day,
                Timestamp::now(),
            );
            let external_order = client
                .submit_order(account, &order, &sample_contract())
                .await
                .unwrap();

            client
                .cancel_order(account, external_order.id())
                .await
                .unwrap();

            (order, external_order)
        }

        async fn next_order_event(
            events: OrderEventStream,
            filter: impl Fn(&OrderEventEntry) -> bool,
        ) -> OrderEventEntry {
            timeout(
                Duration::from_secs(30),
                events.try_filter(|entry| ready(filter(entry))).next(),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        }

        #[tokio::test]
        async fn connect() {
            create_client(100).await;
        }

        #[tokio::test]
        async fn fetch_cash() {
            let (client, account) = create_client(101).await;

            assert!(
                wait_for_account_summary(async || client.cash(account).await.ok())
                    .await
                    .values()
                    .all(|&value| value >= Decimal::ZERO)
            );
        }

        #[tokio::test]
        async fn fetch_buying_power() {
            let (client, account) = create_client(109).await;

            assert!(
                wait_for_account_summary(async || client.buying_power(account).await.ok())
                    .await
                    .amount()
                    >= Decimal::ZERO
            );
        }

        #[tokio::test]
        async fn fetch_positions() {
            let (client, account) = create_client(104).await;

            assert!(client.positions(account).await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn skip_order_events_for_what_if_order() {
            let (client, account) = create_client(108).await;
            let events = client.order_events().await.unwrap();

            let error = client
                .analyze_order(
                    account,
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10_000_000, 0),
                        TimeInForce::Day,
                    ),
                    &sample_contract(),
                )
                .await
                .unwrap_err()
                .to_string();

            assert!(error.starts_with("[201]"), "unexpected error: {error}");

            // The events of a later order come after the what-if order's ones.
            let (_, external_order) = submit_and_cancel_order(&client, account).await;

            assert_eq!(
                next_order_event(events, |entry| !entry.replayed)
                    .await
                    .external_id,
                external_order.id(),
            );
        }

        #[tokio::test]
        async fn echo_order_reference() {
            let (client, account) = create_client(116).await;
            let events = client.order_events().await.unwrap();
            let (order, external_order) = submit_and_cancel_order(&client, account).await;
            let entry = next_order_event(events, |entry| !entry.replayed).await;

            assert_eq!(entry.external_id, external_order.id());
            assert_eq!(entry.order_id, Some(order.id()));
            assert!(matches!(
                next_order_event(client.order_events().await.unwrap(), |entry| {
                    entry.replayed && entry.order_id == Some(order.id())
                })
                .await
                .event,
                OrderEventValue::Cancellation { .. },
            ));
        }

        #[tokio::test]
        async fn subscribe_market_data_stream() {
            let (client, _) = create_client(102).await;
            let mut stream = client
                .subscribe_market_data(&sample_contract())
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
        async fn find_contracts() {
            let (client, _) = create_client(103).await;
            let contracts = client
                .find_contracts("AAPL", Currency::Usd, Some("SMART"))
                .await
                .unwrap();

            assert!(!contracts.is_empty());
            assert!(contracts.iter().all(
                |contract| contract.symbol() == "AAPL" && contract.currency() == Currency::Usd
            ));
        }

        #[tokio::test]
        async fn fetch_stock_rule() {
            let (client, _) = create_client(111).await;
            let rule = client.contract_rule(&sample_contract()).await.unwrap();

            assert_eq!(rule.price_increments()[0].lower_bound(), Decimal::ZERO);
            assert_eq!(rule.lot_size(), None);
        }

        #[tokio::test]
        async fn fetch_etf_rule() {
            let (client, _) = create_client(112).await;

            assert_eq!(
                client
                    .contract_rule(&create_contract("SPY", Currency::Usd))
                    .await
                    .unwrap()
                    .price_increments()[0]
                    .lower_bound(),
                Decimal::ZERO,
            );
        }

        #[tokio::test]
        async fn fetch_euro_stock_rule() {
            let (client, _) = create_client(115).await;

            client
                .contract_rule(&create_contract("SAP", Currency::Eur))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn fetch_rule_with_lot_size() {
            let (client, _) = create_client(113).await;
            let rule = client
                .contract_rule(&create_contract("7203", Currency::Jpy))
                .await
                .unwrap();

            assert_eq!(
                rule.price_increments()[1].lower_bound(),
                Decimal::new(10_000, 0),
            );
            assert_eq!(rule.lot_size(), Some(Decimal::new(100, 0)));
        }

        #[tokio::test]
        async fn reject_rule_of_unknown_contract() {
            let (client, _) = create_client(114).await;

            assert!(
                client
                    .contract_rule(&create_contract("PICCAT", Currency::Usd))
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("[200]"),
            );
        }

        #[tokio::test]
        async fn fetch_trading_days() {
            let (client, _) = create_client(110).await;
            let days = client.trading_days(&sample_contract()).await.unwrap();

            assert!(!days.is_empty());
            assert!(days.is_sorted_by_key(TradingDay::date));
            assert!(
                days.iter()
                    .flat_map(|day| day.sessions().iter().chain(day.regular_sessions()))
                    .all(|session| session.start() < session.end())
            );
        }

        async fn analyze_buy_order(
            client_id: i32,
            r#type: OrderType,
            quantity: Decimal,
        ) -> Result<OrderAnalysis, ExternalBrokerClientError> {
            let (client, account) = create_client(client_id).await;

            client
                .analyze_order(
                    account,
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        r#type,
                        quantity,
                        TimeInForce::Day,
                    ),
                    &sample_contract(),
                )
                .await
        }

        #[tokio::test]
        async fn analyze_market_order() {
            assert!(
                analyze_buy_order(105, OrderType::Market, Decimal::new(5, 0))
                    .await
                    .unwrap()
                    .commission()
                    > Decimal::ZERO
            );
        }

        #[tokio::test]
        async fn analyze_limit_order() {
            assert!(
                analyze_buy_order(
                    106,
                    OrderType::Limit {
                        price: Decimal::new(100, 0),
                    },
                    Decimal::new(10, 0),
                )
                .await
                .unwrap()
                .commission()
                    > Decimal::ZERO
            );
        }

        #[tokio::test]
        async fn reject_oversized_order() {
            let error = analyze_buy_order(107, OrderType::Market, Decimal::new(10_000_000, 0))
                .await
                .unwrap_err()
                .to_string();

            assert!(error.starts_with("[201]"), "unexpected error: {error}");
        }
    }
}
