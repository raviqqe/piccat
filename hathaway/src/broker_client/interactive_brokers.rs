//! A broker client for the Interactive Brokers TWS API.

mod order_result;

use self::order_result::convert_order_updates;
use super::{BrokerClient, BrokerClientError, ExternalOrder, OrderFulfillmentFuture};
use crate::{
    BrokerKind, ContractValue, Currency, CurrencyError, OrderAnalysis, OrderFulfillment, OrderSide,
    OrderType, OrderValue, Position, Tick, TickSet, TimeInForce, broker_client::OrderResultStream,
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
use serde_json::{Value, json};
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
const IB_DIVIDENDS_TICK: &str = "456";
const SHORT_TERM_VOLUME_TICK: &str = "595";
const GENERIC_TICKS: [&str; 5] = [
    HISTORICAL_VOLATILITY_TICK,
    IMPLIED_VOLATILITY_TICK,
    MISC_STATS_TICK,
    IB_DIVIDENDS_TICK,
    SHORT_TERM_VOLUME_TICK,
];
const DELAYED_DATA_NOTICE_CODES: [i32; 2] = [10089, 10167];
const FILLED_ORDER_STATUS: &str = "Filled";

macro_rules! handle_notice {
    ($notice:expr, $format:literal $(, $argument:expr)* $(,)?) => {{
        let notice = $notice;
        let context = format!($format $(, $argument)*);

        if notice.is_error() {
            return Err(BrokerClientError::new(format!(
                "{context} error {}: {}",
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
                "{context} warning",
            );
        } else {
            info!(
                code = notice.code,
                message = notice.message.as_str(),
                "{context} notice",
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
    pub async fn try_new(
        address: &str,
        client_id: i32,
        account_id: &str,
        nagle: bool,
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
            client,
            account_id: account_id.into(),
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
                        warn!(?tick_type, "skipping unsupported tick type");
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
            TickTypes::Notice(notice) => handle_notice!(notice, "market data"),
            TickTypes::Generic(tick) => {
                prices.push(Tick::new(
                    try_tick_type!(tick.tick_type),
                    Decimal::try_from(tick.value)?,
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

        Ok(TickSet::new(prices, sizes))
    }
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
        let mut skipped_tags = vec![];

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
                    skipped_tags.push(summary.tag);
                }
                AccountSummaryResult::End => break,
            }
        }

        if !skipped_tags.is_empty() {
            warn!(
                tags = skipped_tags.join(","),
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

        let contract = Contract::from(contract);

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

    async fn order_results(&self) -> Result<OrderResultStream, BrokerClientError> {
        debug!("subscribing to order updates");

        Ok(Box::pin(convert_order_updates(
            self.client.order_update_stream().await?,
        )))
    }

    async fn submit_order(
        &self,
        order: &crate::Order,
        contract: &crate::Contract,
    ) -> Result<(ExternalOrder, OrderFulfillmentFuture), BrokerClientError> {
        debug!(side = %order.side(), symbol = contract.symbol(), "submitting order");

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
                    false,
                )?,
            )
            .await?;

        Ok((
            ExternalOrder::new(
                order_id.to_string(),
                BrokerKind::InteractiveBrokers,
                read_order_metadata(order_id, subscription.clone()).await?,
            ),
            Box::pin(wait_for_fulfillment(order_id, subscription)),
        ))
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

async fn read_order_metadata(
    order_id: i32,
    mut subscription: Subscription<PlaceOrder>,
) -> Result<Value, BrokerClientError> {
    loop {
        match subscription.next().await.ok_or_else(|| {
            BrokerClientError::new(format!(
                "order {order_id} subscription closed before assignment of a permanent ID",
            ))
        })?? {
            PlaceOrder::OrderStatus(status) if status.perm_id != 0 => {
                return Ok(json!({
                    "perm_id": status.perm_id,
                    "parent_id": status.parent_id,
                    "client_id": status.client_id,
                    "status": status.status,
                }));
            }
            PlaceOrder::OpenOrder(data) if data.order.perm_id != 0 => {
                return Ok(json!({
                    "perm_id": data.order.perm_id,
                    "parent_id": data.order.parent_id,
                    "client_id": data.order.client_id,
                    "status": data.order_state.status,
                }));
            }
            PlaceOrder::Message(notice) => handle_notice!(notice, "order"),
            PlaceOrder::OrderStatus(_)
            | PlaceOrder::OpenOrder(_)
            | PlaceOrder::CommissionReport(_)
            | PlaceOrder::ExecutionData(_) => {}
        }
    }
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
            PlaceOrder::Message(notice) => handle_notice!(notice, "what-if order {order_id}"),
            PlaceOrder::OrderStatus(_)
            | PlaceOrder::ExecutionData(_)
            | PlaceOrder::CommissionReport(_) => {}
        }
    }

    Err(BrokerClientError::new(format!(
        "what-if order {order_id} subscription closed",
    )))
}

async fn wait_for_fulfillment(
    order_id: i32,
    mut subscription: Subscription<PlaceOrder>,
) -> Result<OrderFulfillment, BrokerClientError> {
    let mut last_status = None;
    let mut fill_price = None;
    let mut commissions = vec![];

    while let Some(order) = subscription.next().await.transpose()? {
        match order {
            PlaceOrder::OrderStatus(status) => {
                info!(
                    order_id,
                    perm_id = status.perm_id,
                    status = status.status,
                    filled = status.filled,
                    "order status",
                );

                if status.status == FILLED_ORDER_STATUS {
                    fill_price = Some(status.average_fill_price);
                }

                last_status = Some(status.status);
            }
            PlaceOrder::Message(notice) => handle_notice!(notice, "order {order_id}"),
            PlaceOrder::OpenOrder(data) => {
                info!(
                    order_id,
                    perm_id = data.order.perm_id,
                    status = data.order_state.status,
                    "open order"
                );
            }
            PlaceOrder::ExecutionData(data) => {
                info!(
                    execution_id = data.execution.execution_id,
                    order_id = data.execution.order_id,
                    "execution data received"
                );
            }
            PlaceOrder::CommissionReport(report) => {
                info!(
                    commission = report.commission,
                    commission_currency = report.currency,
                    execution_id = report.execution_id,
                    "commission report received"
                );

                commissions.push((
                    Decimal::try_from(report.commission)?,
                    report.currency.parse()?,
                ));
            }
        }
    }

    if let Some((_, currency)) = commissions.first()
        && !commissions.iter().all(|(_, other)| other == currency)
    {
        Err(BrokerClientError::new(format!(
            "commissions in mixed currencies for order {order_id}",
        )))
    } else if let Some(price) = fill_price
        && last_status.as_deref() == Some(FILLED_ORDER_STATUS)
    {
        Ok(OrderFulfillment::new(
            price.try_into()?,
            commissions.iter().map(|(commission, _)| *commission).sum(),
            commissions
                .first()
                .map(|(_, currency)| *currency)
                .unwrap_or_default(),
        ))
    } else {
        Err(BrokerClientError::new(format!(
            "order {order_id} failed: {}",
            last_status.unwrap_or_default()
        )))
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
            InteractiveBrokersBrokerClient::try_new(GATEWAY_ADDRESS, client_id, ACCOUNT_ID, false)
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
