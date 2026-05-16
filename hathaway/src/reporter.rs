//! A reporter.

// cspell: ignore formatdoc

mod error;

pub use self::error::ReportError;
use crate::{
    Contract, ContractId, Currency, Error, Memory, OrderFulfillment, Portfolio,
    TotalValueCalculator, broker::Broker, memory_store::MemoryStore, order::Order,
    report_client::ReportClient, timer::Timer, trade_store::TradeStore,
};
use alloc::{collections::BTreeMap, sync::Arc};
use chrono::{DateTime, Utc};
use core::time::Duration;
use indoc::formatdoc;
use rust_decimal::Decimal;
use std::collections::HashMap;
use tracing::info;

const EMPTY_SECTION: &str = "- (none)";
const EMPTY_ACTIVITY: &str = "_(no orders in the reporting window)_";
const EMPTY_MEMORIES: &str = "_(no memories recorded)_";
const ACTIVITY_TABLE_HEADER: &str = "\
    | Created | Side | Quantity | Symbol | Currency | Type | Outcome |\n\
    | --- | --- | --- | --- | --- | --- | --- |";
const MEMORY_LIMIT: usize = 64;

/// A reporter.
pub struct Reporter {
    broker: Arc<Broker>,
    total_value_calculator: Arc<TotalValueCalculator>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    memory_store: Arc<dyn MemoryStore + Send + Sync>,
    report_client: Arc<dyn ReportClient + Send + Sync>,
    timer: Arc<dyn Timer + Send + Sync>,
    interval: Duration,
}

impl Reporter {
    /// Creates a reporter.
    pub const fn new(
        broker: Arc<Broker>,
        total_value_calculator: Arc<TotalValueCalculator>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        memory_store: Arc<dyn MemoryStore + Send + Sync>,
        report_client: Arc<dyn ReportClient + Send + Sync>,
        timer: Arc<dyn Timer + Send + Sync>,
        interval: Duration,
    ) -> Self {
        Self {
            broker,
            total_value_calculator,
            trade_store,
            memory_store,
            report_client,
            timer,
            interval,
        }
    }

    /// Runs the reporter loop.
    pub async fn run(&self) -> Result<(), Error> {
        info!(
            interval_seconds = self.interval.as_secs(),
            "starting reporter",
        );

        loop {
            self.report().await?;
            self.timer.sleep(self.interval).await;
        }
    }

    async fn report(&self) -> Result<(), ReportError> {
        let now = self.timer.now().await;
        let portfolio = self.broker.portfolio().await?;
        let order_results = self
            .trade_store
            .order_results(now - self.interval, now)
            .await?;

        let mut contract_ids = portfolio
            .positions()
            .keys()
            .copied()
            .chain(order_results.iter().map(|(order, _)| order.contract_id()))
            .collect::<Vec<_>>();

        contract_ids.sort();
        contract_ids.dedup();

        let contracts = self
            .broker
            .list_contracts(&contract_ids)
            .await?
            .into_iter()
            .map(|contract| (contract.id(), contract))
            .collect::<HashMap<_, _>>();

        self.report_client
            .send(&build_report(
                now,
                self.interval,
                self.broker.paper(),
                &portfolio,
                &contracts,
                &self.total_value_calculator.total_values(&portfolio).await?,
                &order_results,
                &self.memory_store.list(MEMORY_LIMIT).await?,
            )?)
            .await?;

        Ok(())
    }
}

#[expect(clippy::too_many_arguments)]
fn build_report(
    now: DateTime<Utc>,
    interval: Duration,
    paper: bool,
    portfolio: &Portfolio,
    contracts: &HashMap<ContractId, Contract>,
    total_values: &BTreeMap<Currency, Decimal>,
    order_results: &[(Order, Result<OrderFulfillment, String>)],
    memories: &[Memory],
) -> Result<String, ReportError> {
    Ok(formatdoc! {
        "
            # Hathaway report

            - Generated at: {generated}
            - Account type: {kind}
            - Reporting window: {hours} hours

            ## Cash balances

            {cash}

            ## Positions

            {positions}

            ## Total values

            {total_values}

            ## Trading activity

            {activity}

            ## Memories

            {memories}
        ",
        generated = now.to_rfc3339(),
        kind = if paper { "paper" } else { "live" },
        hours = interval.as_secs() / 3600,
        cash = format_currencies(portfolio.cash()),
        positions = format_positions(portfolio, contracts)?,
        total_values = format_currencies(total_values),
        activity = format_activity(order_results, contracts)?,
        memories = format_memories(memories),
    })
}

fn format_currencies(values: &BTreeMap<Currency, Decimal>) -> String {
    join_lines(
        values
            .iter()
            .map(|(currency, amount)| format!("- {currency}: {amount}")),
        EMPTY_SECTION,
    )
}

fn format_positions(
    portfolio: &Portfolio,
    contracts: &HashMap<ContractId, Contract>,
) -> Result<String, ReportError> {
    Ok(join_lines(
        portfolio
            .positions()
            .iter()
            .map(|(contract_id, position)| {
                let contract = lookup_contract(contracts, *contract_id)?;

                Ok(format!(
                    "- {symbol} ({currency}/{exchange}): quantity {quantity}, average cost {cost}",
                    symbol = contract.symbol(),
                    currency = contract.currency(),
                    exchange = contract.exchange(),
                    quantity = position.quantity(),
                    cost = position.average_cost(),
                ))
            })
            .collect::<Result<Vec<_>, ReportError>>()?,
        EMPTY_SECTION,
    ))
}

fn format_activity(
    order_results: &[(Order, Result<OrderFulfillment, String>)],
    contracts: &HashMap<ContractId, Contract>,
) -> Result<String, ReportError> {
    if order_results.is_empty() {
        return Ok(EMPTY_ACTIVITY.into());
    }

    let rows = order_results
        .iter()
        .map(|(order, result)| {
            let contract = lookup_contract(contracts, order.contract_id())?;

            Ok(format!(
                "| {created} | {side} | {quantity} | {symbol} | {currency} | {kind} | {outcome} |",
                created = order.created_at().to_rfc3339(),
                side = order.side(),
                quantity = order.quantity(),
                symbol = contract.symbol(),
                currency = contract.currency(),
                kind = order.r#type(),
                outcome = match result {
                    Ok(fulfillment) => format!(
                        "filled {} @ {} (commission {} {})",
                        fulfillment.quantity(),
                        fulfillment.price(),
                        fulfillment.commission(),
                        fulfillment.commission_currency(),
                    ),
                    Err(message) => format!("failed: {message}"),
                },
            ))
        })
        .collect::<Result<Vec<_>, ReportError>>()?;

    Ok(format!("{ACTIVITY_TABLE_HEADER}\n{}", rows.join("\n")))
}

fn format_memories(memories: &[Memory]) -> String {
    if memories.is_empty() {
        return EMPTY_MEMORIES.into();
    }

    memories
        .iter()
        .map(|memory| format!("### `{}`\n\n{}", memory.key(), memory.value()))
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn lookup_contract(
    contracts: &HashMap<ContractId, Contract>,
    contract_id: ContractId,
) -> Result<&Contract, ReportError> {
    contracts
        .get(&contract_id)
        .ok_or(ReportError::ContractNotFound(contract_id))
}

fn join_lines(lines: impl IntoIterator<Item = String>, empty: &str) -> String {
    let lines = lines.into_iter().collect::<Vec<_>>();

    if lines.is_empty() {
        empty.into()
    } else {
        lines.join("\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ContractStore, ContractValue, OrderSide, OrderType, OrderValue, Position, PriceTickStore,
        Tick, TickType, TimeInForce, TursoContractStore, TursoExternalOrderStore, TursoMemoryStore,
        TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore, broker_client::StubBrokerClient,
        job::TransientJobProcessor, report_client::StubReportClient,
        store::turso::create_test_database, timer::StubTimer,
    };
    use alloc::collections::BTreeSet;

    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_aapl_contract() -> ContractValue {
        ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into())
    }

    fn sample_msft_contract() -> ContractValue {
        ContractValue::new("MSFT".into(), Currency::Usd, "SMART".into())
    }

    fn sample_positions() -> BTreeMap<ContractValue, Position> {
        [(
            sample_aapl_contract(),
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    struct Fixture {
        reporter: Reporter,
        report_client: Arc<StubReportClient>,
        trade_store: Arc<TursoTradeStore>,
        memory_store: Arc<TursoMemoryStore>,
        contract_store: Arc<TursoContractStore>,
    }

    async fn create_fixture(
        cash: BTreeMap<Currency, Decimal>,
        positions: BTreeMap<ContractValue, Position>,
        interval: Duration,
    ) -> Fixture {
        let database = create_test_database().await;
        let contract_store = Arc::new(TursoContractStore::new(database.clone()));
        let price_tick_store = Arc::new(TursoPriceTickStore::new(database.clone()));
        let size_tick_store = Arc::new(TursoSizeTickStore::new(database.clone()));

        let mut contract_ids = BTreeSet::new();
        for value in positions.keys() {
            contract_ids.insert(contract_store.create(value).await.unwrap().id());
        }

        let timer = Arc::new(StubTimer::new(vec![]));
        let trade_store = Arc::new(TursoTradeStore::new(database.clone(), timer.clone()));
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let broker = Arc::new(Broker::new(
            Arc::new(StubBrokerClient::new(cash, positions, vec![])),
            contract_store.clone(),
            price_tick_store.clone(),
            size_tick_store,
            Arc::new(TursoExternalOrderStore::new(database, timer.clone())),
            Arc::new(TransientJobProcessor::new()),
            timer.clone(),
        ));

        for &contract_id in &contract_ids {
            price_tick_store
                .create(
                    contract_id,
                    &[Tick::new(
                        TickType::Last,
                        Decimal::new(16000, 2),
                        Utc::now(),
                    )],
                )
                .await
                .unwrap();
        }

        let report_client = Arc::new(StubReportClient::new());

        Fixture {
            reporter: Reporter::new(
                broker.clone(),
                Arc::new(TotalValueCalculator::new(broker)),
                trade_store.clone(),
                memory_store.clone(),
                report_client.clone(),
                timer.clone(),
                interval,
            ),
            report_client,
            trade_store,
            memory_store,
            contract_store,
        }
    }

    #[tokio::test]
    async fn send_report_with_empty_portfolio() {
        let fixture = create_fixture(
            Default::default(),
            Default::default(),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let sent = fixture.report_client.sent().await;

        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("(none)"));
        assert!(sent[0].contains("(no orders in the reporting window)"));
    }

    #[tokio::test]
    async fn send_report_with_positions_and_cash() {
        let fixture = create_fixture(
            sample_cash(),
            sample_positions(),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let sent = fixture.report_client.sent().await;

        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("AAPL"));
        assert!(sent[0].contains("USD: 100000.00"));
        assert!(sent[0].contains("Reporting window: 24 hours"));
    }

    #[tokio::test]
    async fn include_order_fulfillment_in_report() {
        let fixture = create_fixture(
            sample_cash(),
            sample_positions(),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        let contract_id = fixture
            .contract_store
            .create(&sample_msft_contract())
            .await
            .unwrap()
            .id();

        let order = fixture
            .trade_store
            .create_order(
                &OrderValue::new(
                    contract_id,
                    OrderSide::Buy,
                    OrderType::Market,
                    Decimal::new(5, 0),
                    TimeInForce::FillOrKill,
                ),
                "earnings momentum",
                false,
            )
            .await
            .unwrap();

        fixture
            .trade_store
            .update_order_result(
                order.id(),
                &Ok(OrderFulfillment::new(
                    Decimal::new(30000, 2),
                    Decimal::new(5, 0),
                    Decimal::new(125, 2),
                    Currency::Usd,
                )),
            )
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("MSFT"));
        assert!(report.contains("filled 5 @ 300.00"));
        assert!(report.contains("commission 1.25 USD"));
    }

    #[tokio::test]
    async fn include_order_failure_in_report() {
        let fixture = create_fixture(
            sample_cash(),
            sample_positions(),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        let contract_id = fixture
            .contract_store
            .create(&sample_msft_contract())
            .await
            .unwrap()
            .id();

        let order = fixture
            .trade_store
            .create_order(
                &OrderValue::new(
                    contract_id,
                    OrderSide::Sell,
                    OrderType::Market,
                    Decimal::new(3, 0),
                    TimeInForce::FillOrKill,
                ),
                "exit before earnings",
                false,
            )
            .await
            .unwrap();

        fixture
            .trade_store
            .update_order_result(order.id(), &Err("insufficient liquidity".into()))
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("MSFT"));
        assert!(report.contains("failed: insufficient liquidity"));
    }

    #[tokio::test]
    async fn include_memories_in_report() {
        let fixture = create_fixture(
            Default::default(),
            Default::default(),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture
            .memory_store
            .create("earnings_run", "fade by day three")
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("### `earnings_run`"));
        assert!(report.contains("fade by day three"));
    }

    #[tokio::test]
    async fn report_no_memories_fallback() {
        let fixture = create_fixture(
            Default::default(),
            Default::default(),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("_(no memories recorded)_"));
    }

    mod snapshots {
        use super::*;
        use crate::Contract;
        use chrono::DateTime;
        use insta::assert_snapshot;
        use uuid::Uuid;

        const AAPL: ContractId = ContractId::new(1);
        const MSFT: ContractId = ContractId::new(2);
        const TOYOTA: ContractId = ContractId::new(3);
        const INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

        fn fixed_now() -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-05-15T12:00:00Z")
                .unwrap()
                .into()
        }

        fn fixed_order_time() -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-05-15T03:00:00Z")
                .unwrap()
                .into()
        }

        fn fixed_uuid(value: u128) -> Uuid {
            Uuid::from_u128(value)
        }

        fn contract(id: ContractId, symbol: &str, currency: Currency, exchange: &str) -> Contract {
            Contract::restore(id, symbol.into(), currency, exchange.into())
        }

        fn contracts() -> HashMap<ContractId, Contract> {
            [
                contract(AAPL, "AAPL", Currency::Usd, "SMART"),
                contract(MSFT, "MSFT", Currency::Usd, "SMART"),
                contract(TOYOTA, "7203", Currency::Jpy, "TSEJ"),
            ]
            .into_iter()
            .map(|contract| (contract.id(), contract))
            .collect()
        }

        fn order(
            uuid: u128,
            contract_id: ContractId,
            side: OrderSide,
            r#type: OrderType,
            quantity: Decimal,
        ) -> Order {
            Order::restore(
                fixed_uuid(uuid),
                contract_id,
                side,
                r#type,
                quantity,
                TimeInForce::Day,
                false,
                fixed_order_time(),
            )
        }

        #[test]
        fn build_report_with_empty_portfolio() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    true,
                    &Portfolio::new(Default::default(), Default::default()),
                    &Default::default(),
                    &Default::default(),
                    &[],
                    &[],
                )
                .unwrap()
            );
        }

        #[test]
        fn build_report_with_positions_and_cash() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [
                            (Currency::Usd, Decimal::new(125_000_00, 2)),
                            (Currency::Jpy, Decimal::new(8_000_000, 0)),
                        ]
                        .into(),
                        [
                            (
                                AAPL,
                                Position::new(Decimal::new(10, 0), Decimal::new(15000, 2))
                            ),
                            (
                                TOYOTA,
                                Position::new(Decimal::new(200, 0), Decimal::new(2800, 0))
                            ),
                        ]
                        .into(),
                    ),
                    &contracts(),
                    &[
                        (Currency::Usd, Decimal::new(126_600_00, 2)),
                        (Currency::Jpy, Decimal::new(8_580_000, 0)),
                    ]
                    .into(),
                    &[],
                    &[],
                )
                .unwrap()
            );
        }

        #[test]
        fn build_report_with_fulfilled_order() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                        Default::default(),
                    ),
                    &contracts(),
                    &[(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                    &[(
                        order(
                            0x0000_0000_0000_0001,
                            MSFT,
                            OrderSide::Buy,
                            OrderType::Market,
                            Decimal::new(5, 0),
                        ),
                        Ok(OrderFulfillment::new(
                            Decimal::new(30000, 2),
                            Decimal::new(5, 0),
                            Decimal::new(125, 2),
                            Currency::Usd,
                        )),
                    )],
                    &[],
                )
                .unwrap()
            );
        }

        #[test]
        fn build_report_with_failed_order() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                        Default::default(),
                    ),
                    &contracts(),
                    &[(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                    &[(
                        order(
                            0x0000_0000_0000_0002,
                            MSFT,
                            OrderSide::Sell,
                            OrderType::Limit {
                                price: Decimal::new(30500, 2),
                            },
                            Decimal::new(3, 0),
                        ),
                        Err("insufficient liquidity".into()),
                    )],
                    &[],
                )
                .unwrap()
            );
        }

        #[test]
        fn build_report_with_mixed_orders_and_positions() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [
                            (Currency::Usd, Decimal::new(75_000_00, 2)),
                            (Currency::Jpy, Decimal::new(2_500_000, 0)),
                        ]
                        .into(),
                        [
                            (
                                AAPL,
                                Position::new(Decimal::new(10, 0), Decimal::new(15000, 2))
                            ),
                            (
                                TOYOTA,
                                Position::new(Decimal::new(200, 0), Decimal::new(2800, 0))
                            ),
                        ]
                        .into(),
                    ),
                    &contracts(),
                    &[
                        (Currency::Usd, Decimal::new(76_500_00, 2)),
                        (Currency::Jpy, Decimal::new(3_060_000, 0)),
                    ]
                    .into(),
                    &[
                        (
                            order(
                                0x0000_0000_0000_0003,
                                AAPL,
                                OrderSide::Buy,
                                OrderType::Market,
                                Decimal::new(10, 0),
                            ),
                            Ok(OrderFulfillment::new(
                                Decimal::new(15000, 2),
                                Decimal::new(10, 0),
                                Decimal::new(250, 2),
                                Currency::Usd,
                            )),
                        ),
                        (
                            order(
                                0x0000_0000_0000_0004,
                                MSFT,
                                OrderSide::Sell,
                                OrderType::Limit {
                                    price: Decimal::new(30500, 2),
                                },
                                Decimal::new(3, 0),
                            ),
                            Err("insufficient liquidity".into()),
                        ),
                    ],
                    &[],
                )
                .unwrap()
            );
        }

        #[test]
        fn build_report_with_memories() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                        Default::default(),
                    ),
                    &contracts(),
                    &[(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                    &[],
                    &[
                        Memory::restore(
                            "earnings_run".into(),
                            "fade by day three".into(),
                            DateTime::parse_from_rfc3339("2026-05-15T09:30:00Z")
                                .unwrap()
                                .into(),
                        ),
                        Memory::restore(
                            "macro_outlook".into(),
                            "- watch FOMC minutes\n- copper rolling over".into(),
                            DateTime::parse_from_rfc3339("2026-05-14T18:00:00Z")
                                .unwrap()
                                .into(),
                        ),
                    ],
                )
                .unwrap()
            );
        }
    }
}
